package com.sync.mysql2pgsql.config;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class SyncPropertiesTest {
    @Test
    void serialKdtsIsOptIn() {
        assertThat(new SyncProperties().getSource().isKdtsSerialByDatabase()).isFalse();
        var configured = new Binder(new MapConfigurationPropertySource(Map.of(
                "sync.source.kdts-serial-by-database", "true"
        ))).bind("sync", SyncProperties.class).get();
        assertThat(configured.getSource().isKdtsSerialByDatabase()).isTrue();
    }

    @Test
    void bindsIndependentKingbaseChecksAndCreationSettings() {
        var defaults = new SyncProperties().getKingbase();
        assertThat(defaults.isRequireUtf8GeneralCi()).isTrue();
        assertThat(defaults.isAutoCreateDatabase()).isFalse();
        assertThat(defaults.getMaintenanceDatabase()).isEqualTo("kingbase");
        var configured = new Binder(new MapConfigurationPropertySource(Map.of(
                "sync.kingbase.require-utf8-general-ci", "false",
                "sync.kingbase.auto-create-database", "true",
                "sync.kingbase.maintenance-database", "maintenance"
        ))).bind("sync", SyncProperties.class).get().getKingbase();
        assertThat(configured.isRequireUtf8GeneralCi()).isFalse();
        assertThat(configured.isAutoCreateDatabase()).isTrue();
        assertThat(configured.getMaintenanceDatabase()).isEqualTo("maintenance");
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "mysql|kingbase|''|?tinyInt1isBit=false",
            "mysql|KINGBASE|?tinyInt1isBit=true&keep=1&TINYINT1ISBIT=true&yearIsDateType=true|?keep=1&yearIsDateType=true&tinyInt1isBit=false",
            "mysql|postgresql|?yearIsDateType=true&tinyInt1isBit=true&keep=1|?keep=1&tinyInt1isBit=false&yearIsDateType=false",
            "oracle|kingbase|?keep=1|?keep=1"
    })
    void onlyOverridesParametersForTheSelectedMigration(String source, String target, String options, String expected) {
        SyncProperties properties = new SyncProperties();
        String url = "jdbc:" + source + "://example/db";
        properties.getSource().setType(source);
        properties.getSource().setUrl(url + options);
        properties.getTarget().setType(target);

        assertThat(properties.sourceJdbcUrl()).isEqualTo(url + expected);
        assertThat(properties.getSource().getUrl()).isEqualTo(url + options);
    }
}
