package path.to._40c.nqTicker.abfeed;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The protocol over real sockets, with a stand-in for the tick database. */
@Timeout(30)
class FeedServerTest {

    private static final String SYM = "NIFTY-1";
    private static final MinuteBarBuilder.Bar BAR_1 =
            new MinuteBarBuilder.Bar(1797565500000L, 25800.0, 25810.5, 25799.95, 25805.0, 3000, 3000, 12000000);
    private static final MinuteBarBuilder.Bar BAR_2 =
            new MinuteBarBuilder.Bar(1797565560000L, 25805.0, 25806.0, 25801.0, 25802.35, 1500, 4500, 12000075);

    private final AtomicLong clock = new AtomicLong(1797565600000L);
    private FeedServer server;
    private final List<Client> clients = new ArrayList<>();

    private FeedServer start(BarSource bars, long heartbeatMs, int outbox) throws IOException {
        server = new FeedServer(0, bars, clock::get, heartbeatMs, outbox);
        server.start();
        return server;
    }

    private static BarSource twoBars() {
        return (symbol, sinceMs, nowMs, sink) -> {
            if (!symbol.equals(SYM)) return 0;
            sink.bar(BAR_1);
            sink.bar(BAR_2);
            return 2;
        };
    }

    @AfterEach
    void stop() throws IOException {
        for (Client c : clients) c.socket.close();
        if (server != null) server.close();
    }

    /** A plugin stand-in: collects everything except heartbeats, which it counts. */
    private final class Client {
        final Socket socket;
        final BufferedReader in;
        int heartbeats;

        Client() throws IOException {
            socket = new Socket("127.0.0.1", server.port());
            socket.setSoTimeout(5000);
            in = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.US_ASCII));
            clients.add(this);
        }

        void send(String line) throws IOException {
            socket.getOutputStream().write((line + "\n").getBytes(StandardCharsets.US_ASCII));
            socket.getOutputStream().flush();
        }

        /** The next line that is not a heartbeat; null at end of stream. */
        String next() throws IOException {
            for (;;) {
                String line = in.readLine();
                if (line == null || !line.equals("H")) return line;
                heartbeats++;
            }
        }

        /** Everything that arrives within the given time, heartbeats excluded. */
        List<String> drain(int millis) throws IOException {
            List<String> lines = new ArrayList<>();
            long deadline = System.nanoTime() + millis * 1_000_000L;
            try {
                for (;;) {
                    long left = (deadline - System.nanoTime()) / 1_000_000L;
                    if (left <= 0) break;
                    socket.setSoTimeout((int) left);
                    String line = in.readLine();
                    if (line == null) break;
                    if (line.equals("H")) heartbeats++;
                    else lines.add(line);
                }
            } catch (SocketTimeoutException expected) {
                // time is up
            }
            socket.setSoTimeout(5000);
            return lines;
        }
    }

    private FeedTick tick(String symbol, long cum) {
        return new FeedTick(symbol, clock.incrementAndGet(), 25800.0 + cum % 10, cum, 12000000);
    }

    @Test
    void wireFormatIsWhatThePluginParses() {
        assertEquals("T,NIFTY-1,1797565500123,25802.35,123456,9876543\n",
                FeedServer.tickLine(new FeedTick(SYM, 1797565500123L, 25802.35, 123456, 9876543)));
        assertEquals("B,NIFTY-1,1797565560000,25805.0,25806.0,25801.0,25802.35,1500,4500,12000075\n",
                FeedServer.barLine(SYM, BAR_2));
        assertEquals("E,NIFTY-1,1797565500000\n", FeedServer.endLine(SYM, 1797565500000L));
    }

    @Test
    void onlyHeartbeatsUntilTheFirstRequest() throws Exception {
        start(twoBars(), 100, 64);
        Client c = new Client();
        Thread.sleep(150);                       // let the session register
        for (int i = 0; i < 20; i++) server.publish(tick(SYM, 100 + i));
        assertTrue(c.drain(700).isEmpty());
        assertTrue(c.heartbeats >= 4 && c.heartbeats <= 10, "heartbeats: " + c.heartbeats);
    }

    @Test
    void replayThenBufferedThenLive() throws Exception {
        start(twoBars(), 5000, 64);
        // Ticks consumed before the client asked: the database may not have them yet.
        FeedTick early1 = tick(SYM, 4600);
        FeedTick early2 = tick(SYM, 4700);
        server.publish(early1);
        server.publish(tick("OTHER", 1));
        server.publish(early2);

        Client c = new Client();
        c.send("S,NIFTY-1,1797565500000");
        assertEquals(FeedServer.barLine(SYM, BAR_1).strip(), c.next());
        assertEquals(FeedServer.barLine(SYM, BAR_2).strip(), c.next());
        assertEquals("E,NIFTY-1,1797565500000", c.next());
        assertEquals(FeedServer.tickLine(early1).strip(), c.next());
        assertEquals(FeedServer.tickLine(early2).strip(), c.next());

        FeedTick live = tick(SYM, 4800);
        server.publish(live);
        server.publish(tick("OTHER", 2));         // never asked for
        server.publish(new FeedTick(SYM, clock.incrementAndGet(), 0.0, 4900, 1));   // no price: dropped
        assertEquals(List.of(FeedServer.tickLine(live).strip()), c.drain(400));
    }

    @Test
    void bufferedTicksOlderThanTheWindowAreNotSent() throws Exception {
        start(twoBars(), 5000, 64);
        server.publish(tick(SYM, 4600));
        clock.addAndGet(FeedServer.RECENT_WINDOW_MS + 1000);
        FeedTick recent = tick(SYM, 4700);
        server.publish(recent);

        Client c = new Client();
        c.send("S,NIFTY-1,1");
        List<String> lines = c.drain(500);
        assertEquals(List.of(FeedServer.barLine(SYM, BAR_1).strip(), FeedServer.barLine(SYM, BAR_2).strip(),
                "E,NIFTY-1,1", FeedServer.tickLine(recent).strip()), lines);
    }

    @Test
    void ticksArrivingDuringAReplayFollowIt() throws Exception {
        CountDownLatch reading = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        start((symbol, sinceMs, nowMs, sink) -> {
            sink.bar(BAR_1);
            reading.countDown();
            release.await();
            return 1;
        }, 5000, 64);

        Client c = new Client();
        c.send("S,NIFTY-1,7");
        assertTrue(reading.await(5, TimeUnit.SECONDS));
        FeedTick during1 = tick(SYM, 5000);
        FeedTick during2 = tick(SYM, 5100);
        server.publish(during1);
        server.publish(during2);
        release.countDown();

        assertEquals(List.of(FeedServer.barLine(SYM, BAR_1).strip(), "E,NIFTY-1,7",
                FeedServer.tickLine(during1).strip(), FeedServer.tickLine(during2).strip()), c.drain(500));
    }

    @Test
    void clientsAreIndependent() throws Exception {
        start(twoBars(), 5000, 64);
        Client a = new Client();
        Client b = new Client();
        a.send("S,NIFTY-1,10");
        assertEquals(3, a.drain(400).size());
        assertTrue(b.drain(100).isEmpty());

        FeedTick t1 = tick(SYM, 6000);
        server.publish(t1);
        assertEquals(List.of(FeedServer.tickLine(t1).strip()), a.drain(300));
        assertTrue(b.drain(100).isEmpty());

        // B joins later and gets its own replay, with the tick A already has as a buffered tick.
        b.send("S,NIFTY-1,20");
        assertEquals(List.of(FeedServer.barLine(SYM, BAR_1).strip(), FeedServer.barLine(SYM, BAR_2).strip(),
                "E,NIFTY-1,20", FeedServer.tickLine(t1).strip()), b.drain(400));
        assertTrue(a.drain(100).isEmpty());

        // A going away does not disturb B.
        a.socket.close();
        Thread.sleep(200);
        FeedTick t2 = tick(SYM, 6100);
        server.publish(t2);
        assertEquals(List.of(FeedServer.tickLine(t2).strip()), b.drain(300));
    }

    @Test
    void malformedRequestsAreIgnored() throws Exception {
        start(twoBars(), 5000, 64);
        Client c = new Client();
        c.send("");
        c.send("X,NIFTY-1,1");
        c.send("S,NIFTY-1");
        c.send("S,NIFTY-1,abc");
        c.send("S,bad symbol,1");
        c.send("S,NIFTY-1,1,extra");
        assertTrue(c.drain(300).isEmpty());
        c.send("S,NIFTY-1,5\r");                   // still served afterwards
        assertEquals(3, c.drain(400).size());
    }

    @Test
    void aClientThatFallsBehindIsDisconnected() throws Exception {
        CountDownLatch reading = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        start((symbol, sinceMs, nowMs, sink) -> {
            reading.countDown();
            release.await();
            return 0;
        }, 5000, 8);

        Client slow = new Client();
        slow.send("S,NIFTY-1,1");
        assertTrue(reading.await(5, TimeUnit.SECONDS));
        long started = System.nanoTime();
        for (int i = 0; i < 9; i++) server.publish(tick(SYM, 7000 + i));   // one more than fits
        assertTrue(System.nanoTime() - started < 1_000_000_000L, "publish must not block");

        assertNull(slow.next(), "connection should be closed, with no E line");
        release.countDown();

        // The server carries on for everyone else.
        Client fresh = new Client();
        Thread.sleep(150);
        assertFalse(fresh.socket.isClosed());
    }

    @Test
    void aFailedReplayClosesTheConnectionWithoutAnEndLine() throws Exception {
        start((symbol, sinceMs, nowMs, sink) -> {
            sink.bar(BAR_1);
            throw new java.sql.SQLException("database is not there");
        }, 5000, 64);
        Client c = new Client();
        c.send("S,NIFTY-1,1");
        List<String> lines = new ArrayList<>();
        for (String line; (line = c.next()) != null; ) lines.add(line);
        assertTrue(lines.stream().noneMatch(l -> l.startsWith("E,")), lines.toString());
    }
}
