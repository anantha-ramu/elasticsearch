/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.snapshots;

import org.elasticsearch.snapshots.ClusterInfoCollector.ClusterInfo;
import org.elasticsearch.snapshots.ClusterInfoCollector.IlmPolicyInfo;
import org.elasticsearch.snapshots.ClusterInfoCollector.LiveIndex;
import org.elasticsearch.snapshots.ClusterInfoCollector.MountInfo;
import org.elasticsearch.snapshots.ClusterInfoCollector.NodeInfo;
import org.elasticsearch.snapshots.ClusterInfoCollector.RepositoryInfo;
import org.elasticsearch.snapshots.ClusterInfoCollector.ShardCopySegments;
import org.elasticsearch.snapshots.ClusterInfoCollector.SlmPolicyInfo;
import org.elasticsearch.snapshots.ClusterInfoCollector.UnaffectedMount;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * THROWAWAY incident tooling (do not merge): renders {@link ClusterInfo} as report text and joins a corrupt file to the live segments of
 * its shard.
 */
final class ClusterInfoFormatter {

    private ClusterInfoFormatter() {}

    /** {@code _3a.cfs}, {@code _3a_1.fnm} and {@code _3a_1_Lucene90_0.dvd} all belong to segment {@code _3a}. */
    private static final Pattern SEGMENT_NAME = Pattern.compile("^(_[0-9a-z]+)(?:[._].*)?$");

    /**
     * Files whose name carries a lower-case base-36 generation after the segment name ({@code _3a_1.fnm}, {@code _3a_2.liv},
     * {@code _3a_1_Lucene90_0.dvd}). Such a file can be superseded by a newer generation while the segment itself lives on, so a live
     * segment of the same name does not prove the exact file is still on disk.
     */
    private static final Pattern GENERATION_SPECIFIC = Pattern.compile("^_[0-9a-z]+_[0-9a-z]+[._].*$");

    /** @return the Lucene segment a file belongs to, or null for files that are not segment files, such as {@code segments_N} */
    static String segmentNameOf(String physicalName) {
        if (physicalName == null) {
            return null;
        }
        final Matcher m = SEGMENT_NAME.matcher(physicalName);
        return m.matches() ? m.group(1) : null;
    }

    static boolean isGenerationSpecific(String physicalName) {
        return physicalName != null && GENERATION_SPECIFIC.matcher(physicalName).matches();
    }

    /** What the live cluster says about a corrupt file's segment, without checking that the live index is the one in the snapshots. */
    static String liveMatch(ClusterInfo info, String indexName, int shard, String physicalName) {
        return liveMatch(info, indexName, shard, physicalName, Set.of());
    }

    /**
     * What the live cluster says about a corrupt file's segment.
     *
     * <p>The repository reuses an index's container when an index of the same name is created again, and Lucene segment names restart
     * at {@code _0} in a new index. So a live index with the right name, and even a segment with the right name, may belong to a
     * different index than the one the corrupt blob came from. Each index metadata identifier recorded in the affected snapshots starts
     * with the UUID of the index the snapshot was taken from. If the live index's UUID starts none of them, the result carries a warning
     * that the index was recreated or restored since.
     *
     * <p>The segments are still compared after that warning, because a different UUID does not prove the corrupt file is gone. An index
     * restored from a snapshot of the old index gets a new UUID but the same files. A new snapshot reuses an existing blob for a file
     * with the same name, size and checksum, so the next snapshot of the restored index would reference the corrupt blob again. If the
     * index was recreated with new data instead, a segment with the same name is a coincidence. Comparing the index creation date with
     * the affected snapshots' times tells the two apart.
     *
     * <p>Known limits: a mount of an affected snapshot also has a UUID of its own, so mounts are recognised before the UUID check. The
     * identifiers are per index name, not per corrupt file, so if two incarnations of the same name both have corrupt files, the live
     * index matches both and no warning is given.
     *
     * @param snapshotIndexIdentifiers the index metadata identifiers of this index in the affected snapshots; if empty, the UUID check
     *                                 is skipped
     */
    static String liveMatch(ClusterInfo info, String indexName, int shard, String physicalName, Set<String> snapshotIndexIdentifiers) {
        if (info == null || indexName == null) {
            return null;
        }
        final LiveIndex live = info.liveIndices().get(indexName);
        if (live == null) {
            return "live: not inspected" + survivingCopies(info, indexName);
        }
        if (live.exists() == false) {
            final String surviving = survivingCopies(info, indexName);
            return "live: index absent from cluster" + (surviving.isEmpty() ? " (only snapshots hold this data)" : surviving);
        }
        // A mount has a UUID of its own, so it must be recognised before the UUID check would call it a different index.
        if (info.mounts().stream().anyMatch(m -> m.liveIndex().equals(indexName))) {
            return "live: index is a searchable-snapshot mount of an affected snapshot, so it reads the corrupt blob directly";
        }
        final String prefix = isDifferentIndex(live, snapshotIndexIdentifiers)
            ? "live: " + uuidWarning(live) + survivingCopies(info, indexName) + "; "
            : "live: ";
        final String segment = segmentNameOf(physicalName);
        if (segment == null) {
            return prefix + "not a segment file (" + physicalName + ")";
        }
        if (live.segmentsByShard() == null) {
            return prefix + "segments unavailable";
        }
        final List<ShardCopySegments> copies = live.segmentsByShard().get(shard);
        if (copies == null || copies.isEmpty()) {
            return prefix + "no shard copies reported for shard " + shard;
        }
        final long with = copies.stream().filter(c -> c.segmentNames().contains(segment)).count();
        if (with == 0) {
            return prefix + "segment " + segment + " absent from all " + copies.size() + " copies (merged away; only snapshots hold it)";
        }
        return prefix
            + "segment "
            + segment
            + " present on "
            + with
            + "/"
            + copies.size()
            + " copies"
            + (copies.stream().anyMatch(c -> c.primary() && c.segmentNames().contains(segment)) ? " incl. primary" : ", NOT on primary")
            + (isGenerationSpecific(physicalName) ? "; generation-specific file, exact version may differ" : "");
    }

    /**
     * @return true if the snapshots record which physical index they came from, and the live index is none of them. Each identifier
     *         starts with the index UUID followed by a dash. A UUID can itself contain dashes, so the identifier is never split.
     */
    static boolean isDifferentIndex(LiveIndex live, Set<String> snapshotIndexIdentifiers) {
        if (live == null || live.uuid() == null || snapshotIndexIdentifiers == null || snapshotIndexIdentifiers.isEmpty()) {
            return false;
        }
        return snapshotIndexIdentifiers.stream().noneMatch(identifier -> identifier.startsWith(live.uuid() + "-"));
    }

    /** The warning for a live index whose UUID is not the one recorded in the affected snapshots. */
    static String uuidWarning(LiveIndex live) {
        return "WARNING: live uuid "
            + live.uuid()
            + " is not the uuid in the affected snapshots, so the index was recreated or restored since (created "
            + live.creationDate()
            + "). If it was restored from a snapshot of the old index it can hold the same files, and its next snapshot would reuse the"
            + " corrupt blob; if it was recreated with new data, a matching segment name is a coincidence";
    }

    /** @return "; may survive in ..." naming the mounts of clean snapshots of this index, or an empty string if there are none */
    static String survivingCopies(ClusterInfo info, String indexName) {
        if (info == null || info.unaffectedMounts() == null) {
            return "";
        }
        final List<String> where = new ArrayList<>();
        for (UnaffectedMount m : info.unaffectedMounts()) {
            if (m.forIndex().equals(indexName) && m.inScannedRepository()) {
                where.add(m.liveIndex() + " <- " + m.repository() + "/" + m.snapshotName());
            }
        }
        return where.isEmpty() ? "" : "; data may survive in mount(s) of a clean snapshot, check them: " + String.join(", ", where);
    }

    /** Cluster-wide sections of the report. */
    static void formatCluster(StringBuilder sb, ClusterInfo info) {
        sb.append("== elasticsearch version: ").append(info.esVersion()).append("; nodes by version: ");
        final Map<String, Integer> byVersion = new TreeMap<>();
        for (NodeInfo n : info.nodes()) {
            byVersion.merge(String.valueOf(n.version()), 1, Integer::sum);
        }
        sb.append(byVersion).append('\n');

        final Map<String, Integer> byThreadPool = new TreeMap<>();
        for (NodeInfo n : info.nodes()) {
            byThreadPool.merge(n.azureThreadPool().isEmpty() ? "<unset>" : n.azureThreadPool().toString(), 1, Integer::sum);
        }
        sb.append("== repository_azure thread pool settings (value -> node count): ").append(byThreadPool).append('\n');

        for (RepositoryInfo r : info.repositories()) {
            sb.append("== repository ").append(r.name()).append(" type=").append(r.type()).append(' ').append(r.settings()).append('\n');
        }

        sb.append("== SLM status: ").append(info.slmStatus());
        for (String stat : List.of(
            "retention_runs",
            "retention_failed",
            "retention_timed_out",
            "total_snapshots_taken",
            "total_snapshots_failed",
            "total_snapshots_deleted",
            "total_snapshot_deletion_failures"
        )) {
            if (info.slmStats().get(stat) != null) {
                sb.append(' ').append(stat).append('=').append(info.slmStats().get(stat));
            }
        }
        sb.append('\n');
        for (SlmPolicyInfo p : info.slmPolicies()) {
            sb.append("   slm policy ")
                .append(p.name())
                .append(" repo=")
                .append(p.repository())
                .append(" schedule=")
                .append(p.schedule())
                .append(" retention{expire_after=")
                .append(p.expireAfter())
                .append(", min_count=")
                .append(p.minCount())
                .append(", max_count=")
                .append(p.maxCount())
                .append("} next=")
                .append(p.nextExecution())
                .append("\n      last_success=")
                .append(p.lastSuccess() == null ? "none" : p.lastSuccess())
                .append("\n      last_failure=")
                .append(p.lastFailure() == null ? "none" : p.lastFailure())
                .append('\n');
        }

        if (info.mounts().isEmpty() == false) {
            sb.append("== searchable-snapshot indices reading affected snapshots (live exposure, most urgent)\n");
            for (MountInfo m : info.mounts()) {
                sb.append("   ")
                    .append(m.liveIndex())
                    .append(" <- ")
                    .append(m.repository())
                    .append('/')
                    .append(m.snapshotName())
                    .append(" original=")
                    .append(m.originalIndex())
                    .append(m.partial() ? " (partial/frozen)" : " (fully mounted)")
                    .append("; ");
                appendLive(sb, info, m.live());
                sb.append('\n');
            }
        }

        if (info.unaffectedMounts().isEmpty() == false) {
            sb.append("== searchable-snapshot indices reading a clean snapshot of an affected index (data may survive here)\n");
            for (UnaffectedMount m : info.unaffectedMounts()) {
                sb.append("   ")
                    .append(m.liveIndex())
                    .append(" <- ")
                    .append(m.repository())
                    .append('/')
                    .append(m.snapshotName())
                    .append(" snapshot index=")
                    .append(m.snapshotIndex())
                    .append(" for affected index=")
                    .append(m.forIndex())
                    .append(m.partial() ? " (partial/frozen)" : " (fully mounted)")
                    .append(m.inScannedRepository() ? "" : " (snapshot is NOT in the scanned repository, its blobs were not checked)")
                    .append("; ");
                appendLive(sb, info, m.live());
                sb.append('\n');
            }
        }

        if (info.errors().isEmpty() == false) {
            sb.append("== cluster inspection errors (those pieces are missing above)\n");
            info.errors().forEach(e -> sb.append("   ").append(e).append('\n'));
        }
    }

    /** One line about an affected index's live state, appended to its per-index summary. */
    static void formatIndexLine(StringBuilder sb, ClusterInfo info, String indexName) {
        final LiveIndex live = info.liveIndices().get(indexName);
        sb.append("   ");
        if (live == null) {
            sb.append("live: not inspected\n");
            return;
        }
        appendLive(sb, info, live);
        sb.append('\n');
    }

    private static void appendLive(StringBuilder sb, ClusterInfo info, LiveIndex live) {
        if (live.exists() == false) {
            sb.append("live: index absent from cluster");
            return;
        }
        sb.append("live: docs=")
            .append(live.docs())
            .append(" store=")
            .append(live.storeBytes())
            .append("B shards=")
            .append(live.shards())
            .append("p/")
            .append(live.replicas())
            .append('r')
            .append(" states=")
            .append(live.shardStateCounts());
        if (live.dataStream() != null) {
            final ClusterInfoCollector.DataStreamInfo ds = info.dataStreams().get(live.dataStream());
            sb.append(" dataStream=").append(live.dataStream());
            if (ds != null) {
                sb.append("{managedBy=").append(ds.managedBy()).append(", ilm=").append(ds.ilmPolicy());
                sb.append(", lifecycle=").append(ds.lifecycle());
                if (ds.writeIndex() == null) {
                    sb.append(", WRITE INDEX UNKNOWN");
                } else if (ds.writeIndex().equals(live.name())) {
                    sb.append(", THIS IS THE WRITE INDEX (still receiving writes)");
                } else {
                    sb.append(", not the write index (write index is ").append(ds.writeIndex()).append(')');
                }
                sb.append('}');
            }
        }
        if (live.ilmPolicy() != null) {
            sb.append(" ilm=").append(live.ilmPolicy()).append('/').append(live.ilmPhase()).append('/').append(live.ilmAction());
            sb.append('/').append(live.ilmStep()).append(" age=").append(live.ilmAge());
            final IlmPolicyInfo policy = info.ilmPolicies().get(live.ilmPolicy());
            if (policy != null) {
                sb.append(" deleteAfter=").append(policy.deleteMinAge() == null ? "never" : policy.deleteMinAge());
                if (Boolean.TRUE.equals(policy.deleteSearchableSnapshot())) {
                    sb.append(" (delete also deletes the searchable snapshot)");
                }
            }
            if (live.ilmFailedStep() != null) {
                sb.append(" FAILED_STEP=").append(live.ilmFailedStep());
            }
        } else {
            sb.append(" ilm=none");
        }
        for (String u : live.unassignedDetails()) {
            sb.append("\n      unassigned: ").append(u);
        }
    }
}
