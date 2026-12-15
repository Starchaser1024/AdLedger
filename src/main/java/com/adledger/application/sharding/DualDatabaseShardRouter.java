package com.adledger.application.sharding;

import com.adledger.infrastructure.config.AdLedgerProperties;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.lookup.AbstractRoutingDataSource;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.Statement;
import java.util.Map;
import java.util.function.Supplier;

/**
 * True Dual-Database Physical Sharding Router (2 Physical Databases x 2 Tables = 4 Shards):
 * - ds0 (primary DataSource: ad_ledger)     -> hosts shards {0, 1} (billing_event_0/1, ledger_entry_0/1)
 * - ds1 (isolated HikariDataSource: ad_ledger_ds1) -> hosts shards {2, 3} (billing_event_2/3, ledger_entry_2/3)
 * Uses Spring AbstractRoutingDataSource + ThreadLocal shard context so local transactions bind strictly to ONE physical
 * HikariCP connection pool with zero XA/2PC distributed transaction overhead.
 */
@Component
public class DualDatabaseShardRouter {

    private static final Logger log = LoggerFactory.getLogger(DualDatabaseShardRouter.class);
    private static final ThreadLocal<String> CURRENT_DS = new ThreadLocal<>();

    public static final String DS0 = "ds0";
    public static final String DS1 = "ds1";

    private static final class ShardRoutingDataSource extends AbstractRoutingDataSource {
        @Override
        protected Object determineCurrentLookupKey() {
            String key = CURRENT_DS.get();
            return (key != null) ? key : DS0;
        }
    }

    private final DataSource primaryDataSource;
    private final AdLedgerProperties props;
    private final String primaryUrl;
    private final String username;
    private final String password;

    private HikariDataSource ds1Pool;
    private JdbcTemplate routingJdbc;
    private TransactionTemplate routingTx;

    public DualDatabaseShardRouter(DataSource primaryDataSource,
                                   AdLedgerProperties props,
                                   @Value("${spring.datasource.url}") String primaryUrl,
                                   @Value("${spring.datasource.username}") String username,
                                   @Value("${spring.datasource.password:}") String password) {
        this.primaryDataSource = primaryDataSource;
        this.props = props;
        this.primaryUrl = primaryUrl;
        this.username = username;
        this.password = password;
    }

    @PostConstruct
    public void initDualDatabaseRouter() {
        DataSource effectiveDs1 = primaryDataSource;
        if (props.getSharding().isDualDbEnabled()) {
            String ds1Db = props.getSharding().getDs1Database();
            bootstrapSecondPhysicalDatabase(ds1Db);

            String ds1Url = replaceDatabaseInJdbcUrl(primaryUrl, ds1Db);
            HikariConfig cfg = new HikariConfig();
            cfg.setPoolName("AdLedger-Shard-DS1-Pool");
            cfg.setJdbcUrl(ds1Url);
            cfg.setUsername(username);
            cfg.setPassword(password);
            cfg.setDriverClassName("com.mysql.cj.jdbc.Driver");
            cfg.setMaximumPoolSize(props.getSharding().getDsPoolMaxSize());
            cfg.setMinimumIdle(2);
            cfg.setConnectionTimeout(5000L);
            cfg.setTransactionIsolation("TRANSACTION_READ_COMMITTED");
            this.ds1Pool = new HikariDataSource(cfg);
            effectiveDs1 = this.ds1Pool;
            log.info("Initialized Dual-Database Sharding Router: ds0=ad_ledger (shards 0,1), ds1={} (shards 2,3)", ds1Db);
        }

        ShardRoutingDataSource routingDs = new ShardRoutingDataSource();
        routingDs.setDefaultTargetDataSource(primaryDataSource);
        routingDs.setTargetDataSources(Map.of(
                DS0, primaryDataSource,
                DS1, effectiveDs1
        ));
        routingDs.afterPropertiesSet();

        this.routingJdbc = new JdbcTemplate(routingDs);
        DataSourceTransactionManager txMgr = new DataSourceTransactionManager(routingDs);
        this.routingTx = new TransactionTemplate(txMgr);
    }

    @PreDestroy
    public void closeDs1Pool() {
        if (ds1Pool != null && !ds1Pool.isClosed()) {
            ds1Pool.close();
        }
    }

    public static String dataSourceKeyForShard(int shardIdx) {
        return (GeneticSnowflakeIdGenerator.routeDataSourceByShard(shardIdx) == 0) ? DS0 : DS1;
    }

    public <T> T executeOnShard(int shardIdx, Supplier<T> action) {
        String prev = CURRENT_DS.get();
        CURRENT_DS.set(dataSourceKeyForShard(shardIdx));
        try {
            return action.get();
        } finally {
            if (prev == null) {
                CURRENT_DS.remove();
            } else {
                CURRENT_DS.set(prev);
            }
        }
    }

    public <T> T executeTxOnShard(int shardIdx, Supplier<T> txAction) {
        return executeOnShard(shardIdx, () -> routingTx.execute(status -> txAction.get()));
    }

    public JdbcTemplate jdbc() {
        return routingJdbc;
    }

    private void bootstrapSecondPhysicalDatabase(String ds1Db) {
        if (!ds1Db.matches("[a-zA-Z0-9_]+")) {
            throw new IllegalArgumentException("Unsafe ds1 database identifier: " + ds1Db);
        }
        try (Connection conn = primaryDataSource.getConnection();
             Statement st = conn.createStatement()) {
            st.execute("CREATE DATABASE IF NOT EXISTS `" + ds1Db + "` CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci");
            for (int shard : new int[]{2, 3}) {
                st.execute("CREATE TABLE IF NOT EXISTS `" + ds1Db + "`.billing_event_" + shard + " LIKE ad_ledger.billing_event");
                st.execute("CREATE TABLE IF NOT EXISTS `" + ds1Db + "`.ledger_entry_" + shard + " LIKE ad_ledger.ledger_entry");
                try {
                    st.execute("ALTER TABLE `" + ds1Db + "`.billing_event_" + shard + " ADD COLUMN deduct_token VARCHAR(64) DEFAULT NULL");
                } catch (Exception alreadyExists) {
                    // Column already synced from V7
                }
            }
        } catch (Exception e) {
            throw new IllegalStateException("Failed to bootstrap second physical shard database " + ds1Db, e);
        }
    }

    static String replaceDatabaseInJdbcUrl(String jdbcUrl, String newDb) {
        int qIdx = jdbcUrl.indexOf('?');
        String prefix = (qIdx >= 0) ? jdbcUrl.substring(0, qIdx) : jdbcUrl;
        String query = (qIdx >= 0) ? jdbcUrl.substring(qIdx) : "";
        int lastSlash = prefix.lastIndexOf('/');
        if (lastSlash < 0) {
            throw new IllegalArgumentException("Unexpected JDBC URL format: " + jdbcUrl);
        }
        return prefix.substring(0, lastSlash + 1) + newDb + query;
    }
}
