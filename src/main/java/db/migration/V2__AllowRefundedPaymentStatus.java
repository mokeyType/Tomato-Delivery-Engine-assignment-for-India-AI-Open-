package db.migration;

import org.flywaydb.core.api.migration.BaseJavaMigration;
import org.flywaydb.core.api.migration.Context;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

/**
 * Allows REFUNDED status on payments while remaining compatible with both MySQL 8 and TiDB Serverless.
 * Drops any existing status CHECK constraint if present (MySQL 8 creates an auto-named one from V1).
 */
public class V2__AllowRefundedPaymentStatus extends BaseJavaMigration {

    @Override
    public void migrate(Context context) throws Exception {
        Connection conn = context.getConnection();
        boolean isTiDb = false;
        try (Statement s = conn.createStatement();
             ResultSet rs = s.executeQuery("SELECT VERSION()")) {
            if (rs.next()) {
                String ver = rs.getString(1);
                isTiDb = ver != null && ver.toLowerCase().contains("tidb");
            }
        }
        if (isTiDb) {
            return;
        }

        List<String> statusChecks = new ArrayList<>();
        String findSql = """
                SELECT tc.CONSTRAINT_NAME
                FROM information_schema.TABLE_CONSTRAINTS tc
                JOIN information_schema.CHECK_CONSTRAINTS cc
                  ON tc.CONSTRAINT_SCHEMA = cc.CONSTRAINT_SCHEMA
                 AND tc.CONSTRAINT_NAME = cc.CONSTRAINT_NAME
                WHERE tc.TABLE_SCHEMA = DATABASE()
                  AND tc.TABLE_NAME = 'payments'
                  AND tc.CONSTRAINT_TYPE = 'CHECK'
                  AND cc.CHECK_CLAUSE LIKE '%PENDING%'
                """;
        try (Statement s = conn.createStatement();
             ResultSet rs = s.executeQuery(findSql)) {
            while (rs.next()) {
                statusChecks.add(rs.getString(1));
            }
        }

        try (Statement s = conn.createStatement()) {
            for (String name : statusChecks) {
                s.execute("ALTER TABLE payments DROP CHECK `" + name.replace("`", "") + "`");
            }
            s.execute("ALTER TABLE payments ADD CONSTRAINT chk_payments_status CHECK (status IN ('PENDING','SUCCEEDED','REFUNDED'))");
        }
    }
}
