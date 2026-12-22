# Copyright 2015-2016 Camptocamp SA
# License LGPL-3.0 or later (http://www.gnu.org/licenses/lgpl.html)

# pylint: disable=odoo-addons-relative-import
# we are testing, we want to test as we were an external consumer of the API
import os
import threading
from contextlib import contextmanager
from unittest import mock
from unittest.mock import patch

import psycopg2

from odoo.tests import BaseCase, tagged

from odoo.addons.queue_job.jobrunner import START_DELAY, QueueJobRunnerThread, runner

from .common import load_doctests

load_tests = load_doctests(runner)


@tagged("-at_install", "post_install")
class TestRunner(BaseCase):
    @classmethod
    def _is_open_file_descriptor(cls, fd):
        try:
            os.fstat(fd)
            return True
        except OSError:
            return False

    def test_runner_file_descriptor(self):
        a_runner = runner.QueueJobRunner.from_environ_or_config()

        read_fd, write_fd = a_runner._stop_pipe
        self.assertTrue(self._is_open_file_descriptor(read_fd))
        self.assertTrue(self._is_open_file_descriptor(write_fd))

        del a_runner

        self.assertFalse(self._is_open_file_descriptor(read_fd))
        self.assertFalse(self._is_open_file_descriptor(write_fd))

    def test_runner_file_closed_read_descriptor(self):
        a_runner = runner.QueueJobRunner.from_environ_or_config()

        read_fd, write_fd = a_runner._stop_pipe
        os.close(read_fd)

        del a_runner

        self.assertFalse(self._is_open_file_descriptor(read_fd))
        self.assertFalse(self._is_open_file_descriptor(write_fd))

    def test_runner_file_closed_write_descriptor(self):
        a_runner = runner.QueueJobRunner.from_environ_or_config()

        read_fd, write_fd = a_runner._stop_pipe
        os.close(write_fd)

        del a_runner

        self.assertFalse(self._is_open_file_descriptor(read_fd))
        self.assertFalse(self._is_open_file_descriptor(write_fd))

    def test_runner_stop_interrupts_the_recovery_delay(self):
        """A runner that lost the master election stops without sleeping it out.

        The server joins the runner thread on shutdown, so a stop waiting for
        ERROR_RECOVERY_DELAY held the whole process for up to 5 seconds.
        """
        a_runner = runner.QueueJobRunner.from_environ_or_config()
        election_lost = threading.Event()

        def initialize_databases():
            election_lost.set()
            raise runner.MasterElectionLost("held by another runner")

        with patch.object(
            a_runner, "initialize_databases", side_effect=initialize_databases
        ):
            thread = threading.Thread(target=a_runner.run, daemon=True)
            thread.start()
            self.addCleanup(thread.join)
            self.assertTrue(election_lost.wait(timeout=5))
            a_runner.stop()
            thread.join(timeout=runner.ERROR_RECOVERY_DELAY / 2)
            self.assertFalse(thread.is_alive())

    def test_runner_thread_stop_interrupts_the_start_delay(self):
        thread = QueueJobRunnerThread()
        thread.start()
        self.addCleanup(thread.join)
        thread.stop()
        thread.join(timeout=START_DELAY / 2)
        self.assertFalse(thread.is_alive())


class FakeDatabase:
    """Opens unless its name is in `closed`, and records what is open."""

    closed = set()
    without_queue_job = set()
    failing_select = set()
    attempts = []

    def __init__(self, db_name):
        self.attempts.append(db_name)
        if db_name in self.closed:
            raise psycopg2.OperationalError("not currently accepting connections")
        self.db_name = db_name
        self.has_queue_job = db_name not in self.without_queue_job
        self.is_closed = False

    def close(self):
        self.is_closed = True

    @contextmanager
    def select_jobs(self, where, args):
        if self.db_name in self.failing_select:
            raise psycopg2.OperationalError("terminating connection")
        yield [("root", f"{self.db_name}-job", 1, 0, 10, None, "pending")]


@tagged("-at_install", "post_install")
class TestRunnerUnreachableDatabases(BaseCase):
    def setUp(self):
        super().setUp()
        for name in ("closed", "without_queue_job", "failing_select"):
            setattr(FakeDatabase, name, set())
        FakeDatabase.attempts = []
        self.clock = 1000
        for patcher in (
            mock.patch.object(runner, "Database", FakeDatabase),
            mock.patch.object(runner.time, "monotonic", lambda: self.clock),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)
        self.runner = runner.QueueJobRunner(channel_config_string="root:4")
        self.runner.get_db_names = lambda: ["c", "a", "b"]

    def _job_uuids(self):
        return {job.uuid for job in self.runner.channel_manager.get_jobs_to_run(1)}

    def test_an_unreachable_database_does_not_stop_the_others(self):
        FakeDatabase.closed = {"b"}
        with self.assertLogs(runner._logger, "WARNING") as logs:
            self.runner.initialize_databases()
        self.assertEqual(set(self.runner.db_by_name), {"a", "c"})
        self.assertEqual(self._job_uuids(), {"a-job", "c-job"})
        self.assertEqual(len(logs.output), 1)

    def test_no_reachable_database_is_an_outage(self):
        FakeDatabase.closed = {"a", "b", "c"}
        with (
            self.assertRaises(psycopg2.OperationalError),
            self.assertLogs(runner._logger, "WARNING"),
        ):
            self.runner.initialize_databases()

    def test_a_database_lost_while_reading_its_jobs_is_skipped(self):
        FakeDatabase.failing_select = {"b"}
        with self.assertLogs(runner._logger, "WARNING"):
            self.runner.initialize_databases()
        self.assertEqual(set(self.runner.db_by_name), {"a", "c"})
        self.assertEqual(self._job_uuids(), {"a-job", "c-job"})

    def test_a_database_is_served_once_it_is_back(self):
        FakeDatabase.closed = {"b"}
        with self.assertLogs(runner._logger, "WARNING"):
            self.runner.initialize_databases()
        FakeDatabase.closed = set()

        FakeDatabase.attempts = []
        self.runner.retry_unreachable_databases()
        self.assertEqual(FakeDatabase.attempts, [], "not before its delay")

        self.clock += runner.UNREACHABLE_RETRY_DELAY
        self.runner.retry_unreachable_databases()
        self.assertEqual(FakeDatabase.attempts, ["b"], "the others are left alone")
        self.assertEqual(set(self.runner.db_by_name), {"a", "b", "c"})
        self.assertIn("b-job", self._job_uuids())
        self.assertFalse(self.runner.unreachable_db_names)

    def test_a_database_still_closed_is_tried_again_quietly(self):
        FakeDatabase.closed = {"b"}
        with self.assertLogs(runner._logger, "WARNING"):
            self.runner.initialize_databases()
        self.clock += runner.UNREACHABLE_RETRY_DELAY
        with self.assertNoLogs(runner._logger, "WARNING"):
            self.runner.retry_unreachable_databases()
        self.assertEqual(self.runner.unreachable_db_names, {"b"})

    def test_a_lost_master_election_still_stops_everything(self):
        def lost(db_name):
            raise runner.MasterElectionLost(db_name)

        with (
            mock.patch.object(runner, "Database", lost),
            self.assertRaises(runner.MasterElectionLost),
        ):
            self.runner.initialize_databases()
