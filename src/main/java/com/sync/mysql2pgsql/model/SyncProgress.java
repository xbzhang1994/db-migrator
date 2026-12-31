package com.sync.mysql2pgsql.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

@Data
@Builder(toBuilder = true)
@NoArgsConstructor
@AllArgsConstructor
public class SyncProgress {
    private String taskId;
    private SyncStatus status;
    private SyncPhase currentPhase;
    private int totalTables;
    private int completedTables;
    private String currentTable;
    private int incrementalInserted;
    private int incrementalUpdated;
    private int checkDiffsFound;
    private int checkDiffsFixed;
    private LocalDateTime startTime;
    private LocalDateTime endTime;
    private String errorMessage;
}
