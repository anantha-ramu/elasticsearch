/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.snapshots;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeUnit;
import org.elasticsearch.core.Booleans;
import org.elasticsearch.repositories.blobstore.BlobStoreRepository;
import org.elasticsearch.repositories.blobstore.BlobStoreTestUtil;
import org.elasticsearch.search.SearchResponseUtils;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertHitCount;

/**
 * QA prototype check for the es.qa.skip_shard_list switch (F7(a)), which deletes shard blobs by reading the shard's
 * index-uuid blob instead of listing the shard folder. Only runs when the JVM has the switch on.
 * <p>
 * The repository uses a tiny chunk size, so data files are split into parts and the part-name path runs. Each round
 * changes the documents and flushes, so the snapshots are incremental and share some data files. After every deletion
 * the repository must be consistent (no referenced blob missing, no unreferenced blob left), and every surviving
 * snapshot must restore with its original document count.
 */
public class QaSkipShardListIT extends AbstractSnapshotIntegTestCase {

    public void testDeletesMatchStockWithPartsAndIncrementalSnapshots() throws Exception {
        assumeTrue(
            "only meaningful with -Des.qa.skip_shard_list=true",
            Booleans.parseBoolean(System.getProperty("es.qa.skip_shard_list"), false)
        );
        internalCluster().startMasterOnlyNode();
        internalCluster().startDataOnlyNode();
        final String repo = "repo";
        createRepository(
            repo,
            "fs",
            Settings.builder()
                .put("location", randomRepoPath())
                .put("compress", randomBoolean())
                .put("chunk_size", randomIntBetween(100, 1000), ByteSizeUnit.BYTES)
        );
        final String index = "test-idx";
        createIndex(index, indexSettings(between(1, 3), 0).build());
        ensureGreen(index);

        final Map<String, Long> docCounts = new HashMap<>();
        final List<String> snapshots = new ArrayList<>();
        int nextId = 0;
        final int rounds = between(5, 8);
        for (int round = 0; round < rounds; round++) {
            final int newDocs = between(5, 50);
            for (int i = 0; i < newDocs; i++) {
                indexDoc(index, Integer.toString(nextId++), "field", randomAlphaOfLength(between(10, 200)));
            }
            if (round > 0 && randomBoolean()) {
                client().prepareDelete(index, Integer.toString(randomIntBetween(0, nextId - 1))).get();
            }
            if (randomBoolean()) {
                indicesAdmin().prepareForceMerge(index).setMaxNumSegments(1).get();
            }
            refresh(index);
            final long count = SearchResponseUtils.getTotalHitsValue(prepareSearch(index).setSize(0).setTrackTotalHits(true));
            final String snapshot = "snap-" + round;
            createSnapshot(repo, snapshot, List.of(index));
            snapshots.add(snapshot);
            docCounts.put(snapshot, count);
        }

        final BlobStoreRepository repository = getRepositoryOnMaster(repo);
        while (snapshots.size() > 1) {
            final List<String> toDelete = randomSubsetOf(between(1, Math.min(3, snapshots.size() - 1)), snapshots);
            assertAcked(clusterAdmin().prepareDeleteSnapshot(TEST_REQUEST_TIMEOUT, repo, toDelete.toArray(String[]::new)).get());
            snapshots.removeAll(toDelete);
            BlobStoreTestUtil.assertConsistency(repository);
            for (String snapshot : snapshots) {
                final String restored = "restored-" + snapshot;
                clusterAdmin().prepareRestoreSnapshot(TEST_REQUEST_TIMEOUT, repo, snapshot)
                    .setIndices(index)
                    .setRenamePattern(index)
                    .setRenameReplacement(restored)
                    .setWaitForCompletion(true)
                    .get();
                ensureGreen(restored);
                assertHitCount(prepareSearch(restored).setSize(0).setTrackTotalHits(true), docCounts.get(snapshot));
                assertAcked(indicesAdmin().prepareDelete(restored));
            }
        }
    }
}
