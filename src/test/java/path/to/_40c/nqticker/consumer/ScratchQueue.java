package path.to._40c.nqTicker.consumer;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;

/**
 * One scratch Chronicle queue directory for the whole test JVM.
 *
 * AccelPixConfig.QUEUE_PATH is a static final resolved from the queue.path system property
 * on first class load, so every test class that touches a consumer must agree on the same
 * path, set before any of them loads AccelPixConfig. Reference {@link #PATH} from a static
 * field to get the ordering right.
 */
final class ScratchQueue {

    static final String PATH;

    static {
        String existing = System.getProperty("queue.path");
        if (existing == null || existing.isBlank()) {
            try {
                existing = Files.createTempDirectory("nq-test-queue").toString().replace('\\', '/');
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            System.setProperty("queue.path", existing);
        }
        PATH = existing;
    }

    private ScratchQueue() {}
}
