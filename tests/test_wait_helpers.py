from conftest import resource_port_tracker
from valkey_test_case import ReplicationTestCase
import pytest
import os

NUM_KEYS = 20


class TestWaitHelpers(ReplicationTestCase):
    @pytest.fixture(autouse=True)
    def setup_test(self, setup):
        additional_startup_args = {
            "repl-diskless-sync": "yes",
            "repl-diskless-sync-delay": "0",
        }
        server_path = f"{os.path.dirname(os.path.realpath(__file__))}/.build/binaries/{os.environ['SERVER_VERSION']}/valkey-server"
        self.server, self.client = self.create_server(
            testdir=self.testdir, server_path=server_path, args=additional_startup_args
        )

    def test_wait_for_aof_rewrite_done(self):
        for i in range(NUM_KEYS):
            self.client.set(f"key{i}", "value")
        self.client.config_set("appendonly", "yes")
        self.server.wait_for_aof_rewrite_done()
        assert self.client.info("persistence")["aof_enabled"] == 1

        # Make the next rewrite take about a second, so that it is still running when the wait starts.
        self.client.config_set("rdb-key-save-delay", 50000)
        self.client.bgrewriteaof()
        assert self.client.info("persistence")["aof_rewrite_in_progress"] == 1
        self.server.wait_for_aof_rewrite_done()
        persistence = self.client.info("persistence")
        assert persistence["aof_rewrite_in_progress"] == 0
        assert persistence["aof_rewrite_scheduled"] == 0
        assert persistence["aof_last_bgrewrite_status"] == "ok"

    def test_wait_for_replica_offset_to_sync_up(self):
        self.setup_replication(num_replicas=1)
        replica = self.replicas[0]
        for i in range(NUM_KEYS):
            self.client.set(f"key{i}", "value")
        primary_offset = self.client.info(section="replication")["master_repl_offset"]

        self.waitForReplicaOffsetToSyncUp(self.client, replica)
        replication = replica.client.info(section="replication")
        assert replication["slave_repl_offset"] >= primary_offset
        assert replica.client.dbsize() == NUM_KEYS
