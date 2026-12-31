package com.altinity.clickhouse.sink.connector.db;

import org.apache.commons.lang3.tuple.MutablePair;
import org.junit.Assert;
import org.junit.jupiter.api.Test;

class TableEngineTest {
    @Test
    void identifiesReplicatedKeylessAndCollapsingTables() {
        var metadata = new DBMetadata();
        var keyless = metadata.getEngineFromResponse(
                "ReplicatedMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}') ORDER BY tuple()");
        Assert.assertEquals(DBMetadata.TABLE_ENGINE.REPLICATED_MERGE_TREE, keyless.left);
        Assert.assertTrue(keyless.left.isReplicated());
        Assert.assertNull(keyless.right);
        var collapsing = metadata.getEngineFromResponse(
                "ReplicatedCollapsingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}', `sign`)");
        Assert.assertTrue(collapsing.left.isReplicated() && collapsing.left.isCollapsing());
        Assert.assertEquals("sign", collapsing.right);
        Assert.assertFalse(metadata.getEngineFromResponse("MergeTree ORDER BY tuple()").left.isReplicated());
    }

    @Test
    void parsesEscapedMetadataColumns() {
        DBMetadata metadata = new DBMetadata();
        Assert.assertEquals("_version,__is_deleted", metadata.getEngineFromResponse(
                "ReplicatedReplacingMergeTree('/path,a', '{replica}', `_version`, `__is_deleted`) ORDER BY (id)").right);
        Assert.assertEquals("_version", metadata.getEngineFromResponse("ReplacingMergeTree").right);
        Assert.assertEquals("_sign", metadata.getEngineFromResponse("CollapsingMergeTree(_sign) ORDER BY id").right);
    }

    @Test
    void detectsReplicationFromEngineNameAndIgnoresDelimitersInKeeperPaths() {
        var metadata = new DBMetadata();
        for (String engine : new String[]{"ReplicatedSummingMergeTree", "ReplicatedAggregatingMergeTree"}) {
            Assert.assertTrue(metadata.getEngineFromResponse(engine + "('/path','replica')").left.isReplicated());
        }
        Assert.assertEquals("sign", metadata.getEngineFromResponse(
                "ReplicatedCollapsingMergeTree('/p(a,b)','r', sign) ORDER BY (id)").right);
        Assert.assertEquals("_version", metadata.getEngineFromResponse(
                "ReplacingMergeTree ORDER BY (id)").right);
    }

    @Test
    public void testGetEngineFromResponse() {

        String replacingMergeTree = "ReplacingMergeTree(ver) PRIMARY KEY dept_no ORDER BY dept_no SETTINGS index_granularity = 8192";
        MutablePair<DBMetadata.TABLE_ENGINE, String> replacingMergeTreeResult = new DBMetadata().getEngineFromResponse(replacingMergeTree);

        Assert.assertTrue(replacingMergeTreeResult.getRight().equalsIgnoreCase("ver"));
        Assert.assertTrue(replacingMergeTreeResult.getLeft().getEngine().equalsIgnoreCase(DBMetadata.TABLE_ENGINE.REPLACING_MERGE_TREE.getEngine()));

        String replacingMergeTreeWIsDeletedColumn = "ReplacingMergeTree(ver, is_deleted) PRIMARY KEY dept_no ORDER BY dept_no SETTINGS index_granularity = 8192";
        MutablePair<DBMetadata.TABLE_ENGINE, String> replacingMergeTreeWIsDeletedColumnResult = new DBMetadata().getEngineFromResponse(replacingMergeTreeWIsDeletedColumn);

        Assert.assertTrue(replacingMergeTreeWIsDeletedColumnResult.getRight().equalsIgnoreCase("ver, is_deleted"));
        Assert.assertTrue(replacingMergeTreeWIsDeletedColumnResult.getLeft().getEngine().equalsIgnoreCase(DBMetadata.TABLE_ENGINE.REPLACING_MERGE_TREE.getEngine()));

        String replicatedReplacingMergeTree = "ReplicatedReplacingMergeTree('/clickhouse/{cluster}/tables/dashboard_mysql_replication/favourite_products', '{replica}', ver) ORDER BY id SETTINGS allow_nullable_key = 1, index_granularity = 8192";

        MutablePair<DBMetadata.TABLE_ENGINE, String> replicatedReplacingMergeTreeResult = new DBMetadata().getEngineFromResponse(replicatedReplacingMergeTree);

        Assert.assertTrue(replicatedReplacingMergeTreeResult.getRight().equalsIgnoreCase("ver"));
        Assert.assertTrue(replicatedReplacingMergeTreeResult.getLeft().getEngine().equalsIgnoreCase(DBMetadata.TABLE_ENGINE.REPLICATED_REPLACING_MERGE_TREE.getEngine()));


        String replicatedReplacingMergeTreeWIsDeletedColumn = "ReplicatedReplacingMergeTree('/clickhouse/tables/{shard}/temporal_types_DATETIME4', '{replica}', _version, is_deleted) ORDER BY tuple()";
        MutablePair<DBMetadata.TABLE_ENGINE, String> replicatedReplacingMergeTreeWIsDeletedColumnResult = new DBMetadata().getEngineFromResponse(replicatedReplacingMergeTreeWIsDeletedColumn);

        Assert.assertTrue(replicatedReplacingMergeTreeWIsDeletedColumnResult.getRight().equalsIgnoreCase("_version,is_deleted"));
        Assert.assertTrue(replicatedReplacingMergeTreeWIsDeletedColumnResult.getLeft().getEngine().equalsIgnoreCase(DBMetadata.TABLE_ENGINE.REPLICATED_REPLACING_MERGE_TREE.getEngine()));

    }

}
