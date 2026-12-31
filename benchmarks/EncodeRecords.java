import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.kafka.clients.producer.ProducerInterceptor;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;

/**
 * Gives kafka-producer-perf-test the work that the other programs of the benchmark do.
 *
 * <p>The tool can only send bytes that are ready. With {@code --payload-monotonic} it sends the
 * numbers 0, 1, 2 and so on. This class puts the record with that number in their place: it
 * encodes the record as JSON at that moment, and adds its key.
 */
public class EncodeRecords implements ProducerInterceptor<byte[], byte[]> {
    private final ObjectMapper json = new ObjectMapper();
    private List<Map<?, ?>> records;

    /** Reads the records before the tool starts its clock. */
    @Override
    public void configure(Map<String, ?> settings) {
        try (Stream<String> lines = Files.lines(Path.of((String) settings.get("records.file")))) {
            records = lines.<Map<?, ?>>map(this::read).toList();
        } catch (IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    private Map<?, ?> read(String line) {
        try {
            return json.readValue(line, Map.class);
        } catch (IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    @Override
    public ProducerRecord<byte[], byte[]> onSend(ProducerRecord<byte[], byte[]> sent) {
        try {
            int number = Integer.parseInt(new String(sent.value(), StandardCharsets.UTF_8));
            Map<?, ?> record = records.get(number);
            byte[] key = ((String) record.get("key")).getBytes(StandardCharsets.UTF_8);
            return new ProducerRecord<>(sent.topic(), key, json.writeValueAsBytes(record));
        } catch (Exception error) {
            // The producer would log the error and send the number
            error.printStackTrace();
            Runtime.getRuntime().halt(1);
            return sent;
        }
    }

    @Override
    public void onAcknowledgement(RecordMetadata metadata, Exception error) {}

    @Override
    public void close() {}
}
