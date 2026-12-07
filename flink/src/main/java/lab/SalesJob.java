package lab;

import java.time.LocalDate;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.JdbcSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public final class SalesJob {
    private static final ObjectMapper JSON = new ObjectMapper();

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(5_000);

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(System.getenv("KAFKA_BOOTSTRAP_SERVERS"))
                .setTopics(System.getenv("KAFKA_TOPIC"))
                .setGroupId("flink-sales-star")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        env.fromSource(source, WatermarkStrategy.noWatermarks(), "Kafka sales JSON")
                .map(SalesJob::toStar).name("Project date, dimensions and fact")
                .addSink(JdbcSink.sink(
                        "CALL mart.write_sale(CAST(? AS jsonb))",
                        (statement, sale) -> statement.setString(1, sale),
                        JdbcExecutionOptions.builder()
                                .withBatchSize(200).withBatchIntervalMs(500).withMaxRetries(5).build(),
                        new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                                .withUrl(System.getenv("POSTGRES_URL"))
                                .withDriverName("org.postgresql.Driver")
                                .withUsername(System.getenv("POSTGRES_USER"))
                                .withPassword(System.getenv("POSTGRES_PASSWORD"))
                                .build()))
                .name("PostgreSQL star");
        env.execute("Sales from Kafka to PostgreSQL");
    }

    private static String toStar(String message) throws Exception {
        JsonNode row = JSON.readTree(message);
        LocalDate day = LocalDate.parse(row.required("sale_date").asText());
        ObjectNode star = JSON.createObjectNode();
        star.putObject("date").put("sale_date", day.toString())
                .put("sale_year", day.getYear()).put("sale_month", day.getMonthValue())
                .put("sale_quarter", (day.getMonthValue() - 1) / 3 + 1);
        star.set("customer", project(row, "source_file", "sale_customer_id AS customer_id",
                "customer_first_name AS first_name", "customer_last_name AS last_name",
                "customer_age AS age", "customer_email AS email", "customer_country AS country",
                "customer_postal_code AS postal_code", "customer_pet_type AS pet_type",
                "customer_pet_name AS pet_name", "customer_pet_breed AS pet_breed"));
        star.set("seller", project(row, "source_file", "sale_seller_id AS seller_id",
                "seller_first_name AS first_name", "seller_last_name AS last_name",
                "seller_email AS email", "seller_country AS country", "seller_postal_code AS postal_code"));
        star.set("product", project(row, "source_file", "sale_product_id AS product_id",
                "product_name AS name", "product_category AS category", "product_price AS price",
                "product_quantity AS stock_quantity", "pet_category", "product_weight AS weight",
                "product_color AS color", "product_size AS size", "product_brand AS brand",
                "product_material AS material", "product_description AS description",
                "product_rating AS rating", "product_reviews AS review_count",
                "product_release_date AS release_date", "product_expiry_date AS expiry_date"));
        star.set("store", project(row, "store_email AS email", "store_name AS name",
                "store_location AS location", "store_city AS city", "store_state AS state_code",
                "store_country AS country", "store_phone AS phone"));
        star.set("supplier", project(row, "supplier_email AS email", "supplier_name AS name",
                "supplier_contact AS contact_name", "supplier_phone AS phone",
                "supplier_address AS address", "supplier_city AS city", "supplier_country AS country"));
        star.set("sale", project(row, "source_file", "id AS source_id", "sale_date",
                "sale_customer_id AS customer_id", "sale_seller_id AS seller_id",
                "sale_product_id AS product_id", "store_email", "supplier_email",
                "sale_quantity AS quantity", "sale_total_price AS total_price"));
        return JSON.writeValueAsString(star);
    }

    private static ObjectNode project(JsonNode row, String... columns) {
        ObjectNode result = JSON.createObjectNode();
        for (String column : columns) {
            String[] parts = column.split(" AS ", 2);
            result.set(parts[parts.length - 1], row.required(parts[0]));
        }
        return result;
    }
}
