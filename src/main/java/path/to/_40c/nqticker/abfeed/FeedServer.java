package path.to._40c.nqTicker.abfeed;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongSupplier;
import java.util.regex.Pattern;

/**
 * TCP server for the AmiBroker data plugin (accelpix-ab-bridge). The plugin is the client.
 * The wire contract is the plugin's protocol.h; ASCII lines ending in '\n':
 *
 *   plugin -> server   S,<symbol>,<sinceMs>
 *   server -> plugin   B,<symbol>,<startMs>,<open>,<high>,<low>,<close>,<volume>,<cumVolume>,<oi>
 *                      E,<symbol>,<sinceMs>
 *                      T,<symbol>,<ms>,<ltp>,<cumVolume>,<oi>
 *                      H
 *
 * Each connection has a reader thread, which only parses requests, and a sender thread,
 * which is the only writer of the socket. Everything a client is to receive goes through its
 * bounded outbound queue in order, so a replay (B lines, E) is followed by the ticks buffered
 * while the database was behind and then by the live ticks that queued up meanwhile.
 *
 * {@link #publish} is called on the tick consumer thread and never blocks: it does no I/O
 * and holds no lock across I/O. A client that cannot keep up overflows its queue and is
 * disconnected; the plugin reconnects and asks for what it missed.
 */
public final class FeedServer implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(FeedServer.class);

    /** The plugin drops a link after 15 s of silence. */
    public static final long HEARTBEAT_MS = 5_000;
    /** Ticks and requests waiting for one client. At 4 ticks/s this is over half an hour. */
    public static final int OUTBOX_CAPACITY = 8192;
    /**
     * How far back ticks are kept in memory to cover what SqliteTickWriter has not committed
     * yet. The writer commits every batch as it arrives (at most 20 ticks, waiting no longer
     * than 200 ms for the first), so 60 s is a wide margin.
     */
    public static final long RECENT_WINDOW_MS = 60_000;
    public static final int RECENT_MAX_PER_SYMBOL = 20_000;

    private static final int MAX_CLIENTS = 16;
    private static final int MAX_SYMBOLS_PER_CLIENT = 64;
    private static final int MAX_LINE = 256;
    private static final Pattern SYMBOL = Pattern.compile("[A-Za-z0-9_.&-]{1,64}");
    private static final byte[] HEARTBEAT = {'H', '\n'};

    private record ReplayRequest(String symbol, long sinceMs) {}

    private final int port;
    private final BarSource bars;
    private final LongSupplier clock;
    private final long heartbeatMs;
    private final int outboxCapacity;
    private final RecentTicks recent = new RecentTicks(RECENT_WINDOW_MS, RECENT_MAX_PER_SYMBOL);
    private final CopyOnWriteArrayList<Session> sessions = new CopyOnWriteArrayList<>();
    private final ExecutorService closer = Executors.newSingleThreadExecutor(r -> daemon(r, "ab-feed-closer"));

    private ServerSocket server;
    private volatile boolean running;
    private int sessionCount;

    public FeedServer(int port, BarSource bars, LongSupplier clock) {
        this(port, bars, clock, HEARTBEAT_MS, OUTBOX_CAPACITY);
    }

    public FeedServer(int port, BarSource bars, LongSupplier clock, long heartbeatMs, int outboxCapacity) {
        this.port = port;
        this.bars = bars;
        this.clock = clock;
        this.heartbeatMs = heartbeatMs;
        this.outboxCapacity = outboxCapacity;
    }

    /** Binds 127.0.0.1 only and starts accepting. Throws when the port is taken. */
    public void start() throws IOException {
        server = new ServerSocket();
        server.bind(new InetSocketAddress(InetAddress.getByAddress(new byte[] {127, 0, 0, 1}), port));
        running = true;
        daemon(this::acceptLoop, "ab-feed-accept").start();
        log.info("[ab-feed] Listening on 127.0.0.1:{}", server.getLocalPort());
    }

    public int port() {
        return server.getLocalPort();
    }

    /**
     * Hands one tick to every client subscribed to its symbol. Called on the tick consumer
     * thread; never blocks.
     */
    public void publish(FeedTick tick) {
        if (tick.symbol() == null || !(tick.ltp() > 0) || Double.isInfinite(tick.ltp())) return;
        recent.add(tick);
        for (Session s : sessions) {
            if (s.subscribed.contains(tick.symbol()) && !s.outbox.offer(tick)) {
                drop(s, "outbound queue full");
            }
        }
    }

    /** Takes the session out of the fan-out now and closes its socket on another thread. */
    private void drop(Session s, String reason) {
        if (sessions.remove(s)) closer.execute(() -> s.close(reason));
    }

    @Override
    public void close() {
        running = false;
        try { if (server != null) server.close(); } catch (IOException ignored) {}
        for (Session s : sessions) s.close("server stopping");
        closer.shutdown();
    }

    private void acceptLoop() {
        while (running) {
            try {
                Socket socket = server.accept();
                if (sessions.size() >= MAX_CLIENTS) {
                    log.warn("[ab-feed] Connection refused: {} clients already connected", MAX_CLIENTS);
                    socket.close();
                    continue;
                }
                socket.setTcpNoDelay(true);
                Session s = new Session(socket, ++sessionCount);
                sessions.add(s);
                s.start();
            } catch (IOException e) {
                if (running) log.warn("[ab-feed] Accept failed: {}", e.toString());
            }
        }
    }

    private static Thread daemon(Runnable r, String name) {
        Thread t = new Thread(r, name);
        t.setDaemon(true);
        return t;
    }

    // ── Wire format ───────────────────────────────────────────────────────────

    public static String tickLine(FeedTick t) {
        return "T," + t.symbol() + ',' + t.ms() + ',' + t.ltp() + ',' + t.cumVolume() + ',' + t.oi() + '\n';
    }

    public static String barLine(String symbol, MinuteBarBuilder.Bar b) {
        return "B," + symbol + ',' + b.startMs() + ',' + b.open() + ',' + b.high() + ',' + b.low() + ','
                + b.close() + ',' + b.volume() + ',' + b.cumVolume() + ',' + b.oi() + '\n';
    }

    public static String endLine(String symbol, long sinceMs) {
        return "E," + symbol + ',' + sinceMs + '\n';
    }

    // ── One connection ────────────────────────────────────────────────────────

    private final class Session {

        private final Socket socket;
        private final String name;
        private final ArrayBlockingQueue<Object> outbox = new ArrayBlockingQueue<>(outboxCapacity);
        private final Set<String> subscribed = ConcurrentHashMap.newKeySet();
        private final AtomicBoolean closed = new AtomicBoolean();
        private final Thread reader;
        private final Thread sender;
        private OutputStream out;      // sender thread only
        private long nextHeartbeat;    // sender thread only, System.nanoTime() based

        Session(Socket socket, int id) {
            this.socket = socket;
            this.name = "client-" + id;
            this.reader = daemon(this::readLoop, "ab-feed-" + name + "-reader");
            this.sender = daemon(this::sendLoop, "ab-feed-" + name + "-sender");
        }

        void start() {
            log.info("[ab-feed] {} connected from {}", name, socket.getRemoteSocketAddress());
            reader.start();
            sender.start();
        }

        void close(String reason) {
            if (!closed.compareAndSet(false, true)) return;
            sessions.remove(this);
            log.info("[ab-feed] {} closed: {}", name, reason);
            try { socket.close(); } catch (IOException ignored) {}
            sender.interrupt();
        }

        // Reader: parses requests and queues them. Never writes to the socket.
        private void readLoop() {
            try {
                InputStream in = socket.getInputStream();
                byte[] buffer = new byte[1024];
                StringBuilder line = new StringBuilder();
                int n;
                while ((n = in.read(buffer)) > 0) {
                    for (int i = 0; i < n; i++) {
                        char c = (char) (buffer[i] & 0xFF);
                        if (c == '\n') {
                            onLine(line.toString());
                            line.setLength(0);
                        } else if (line.length() >= MAX_LINE) {
                            close("request line too long");
                            return;
                        } else {
                            line.append(c);
                        }
                    }
                }
                close("client disconnected");
            } catch (IOException e) {
                close("read failed: " + e.getMessage());
            }
        }

        private void onLine(String raw) {
            String[] f = raw.strip().split(",", -1);
            if (f.length == 3 && f[0].equals("S") && SYMBOL.matcher(f[1]).matches()) {
                try {
                    long sinceMs = Long.parseLong(f[2]);
                    if (!outbox.offer(new ReplayRequest(f[1], sinceMs))) drop(this, "outbound queue full");
                    return;
                } catch (NumberFormatException ignored) {
                    // falls through to the warning
                }
            }
            log.warn("[ab-feed] {} sent a line that is not a valid request ({} chars); ignored",
                    name, raw.length());
        }

        // Sender: the only writer of the socket.
        private void sendLoop() {
            try {
                out = new BufferedOutputStream(socket.getOutputStream(), 32 * 1024);
                nextHeartbeat = System.nanoTime() + heartbeatMs * 1_000_000L;
                while (!closed.get()) {
                    long wait = nextHeartbeat - System.nanoTime();
                    Object item = wait > 0 ? outbox.poll(wait, TimeUnit.NANOSECONDS) : outbox.poll();
                    heartbeatIfDue();
                    if (item instanceof FeedTick tick) {
                        write(tickLine(tick));
                        if (log.isDebugEnabled()) log.debug("[ab-feed] {} T {}", name, tick);
                    } else if (item instanceof ReplayRequest request) {
                        replay(request);
                    }
                    if (outbox.isEmpty()) out.flush();
                }
            } catch (InterruptedException e) {
                close("interrupted");
            } catch (Exception e) {
                close(e instanceof IOException ? "write failed: " + e.getMessage()
                                               : "replay failed: " + e);
            }
        }

        private void replay(ReplayRequest request) throws Exception {
            String symbol = request.symbol();
            if (!subscribed.contains(symbol) && subscribed.size() >= MAX_SYMBOLS_PER_CLIENT) {
                throw new IOException("too many symbols requested");
            }
            // Order matters. From this line on, live ticks of the symbol queue up behind this
            // replay. The buffered ticks are copied after that, so a tick is always in the
            // copy, in the queue or in both, never in neither.
            subscribed.add(symbol);
            long nowMs = clock.getAsLong();
            List<FeedTick> buffered = recent.snapshot(symbol, nowMs);

            long started = System.nanoTime();
            int sent = bars.replay(symbol, request.sinceMs(), nowMs, new BarSource.Sink() {
                @Override public void bar(MinuteBarBuilder.Bar bar) throws IOException {
                    write(barLine(symbol, bar));
                }
                @Override public void progress() throws IOException {
                    heartbeatIfDue();
                }
            });
            write(endLine(symbol, request.sinceMs()));
            for (FeedTick tick : buffered) write(tickLine(tick));
            out.flush();
            log.info("[ab-feed] {} replay {} since {}: {} bars in {} ms, then {} buffered ticks",
                    name, symbol, request.sinceMs(), sent,
                    (System.nanoTime() - started) / 1_000_000L, buffered.size());
        }

        private void heartbeatIfDue() throws IOException {
            long now = System.nanoTime();
            if (now - nextHeartbeat < 0) return;
            out.write(HEARTBEAT);
            out.flush();
            nextHeartbeat = now + heartbeatMs * 1_000_000L;
        }

        private void write(String line) throws IOException {
            out.write(line.getBytes(StandardCharsets.US_ASCII));
        }
    }
}
