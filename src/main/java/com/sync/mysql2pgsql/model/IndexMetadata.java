package com.sync.mysql2pgsql.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.ArrayList;
import java.util.List;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class IndexMetadata {
    private String indexName;
    private boolean unique;
    private String indexType;  // BTREE, HASH, FULLTEXT, SPATIAL

    @Builder.Default
    private List<String> columns = new ArrayList<>();
}
