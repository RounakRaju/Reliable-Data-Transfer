import java.io.*;
import java.net.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

public class Sender {

    private final String[] packets;
    private int base = 0;      // absolute index into packets[]
    private int nextSeq = 0;   // absolute index into packets[]
    private final Object lock = new Object();

    private volatile boolean allAcked = false;
    private volatile boolean timerRunning = false;

    private ScheduledExecutorService timer;
    private ScheduledFuture<?> timerTask;

    private DatagramSocket sendSocket;
    private DatagramSocket ackSocket;
    private InetAddress receiverAddress;

    private NetworkSimulator sim;

    private final AtomicInteger totalSent    = new AtomicInteger(0);
    private final AtomicInteger totalRetx    = new AtomicInteger(0);
    private final AtomicInteger totalDropped = new AtomicInteger(0);

    public Sender(String message, NetworkSimulator simulator) throws Exception {
        String[] words = message.trim().split("\\s+");
        packets = words;

        sendSocket      = new DatagramSocket();
        ackSocket       = new DatagramSocket(Config.SENDER_PORT);
        receiverAddress = InetAddress.getByName(Config.HOST);
        sim             = simulator;
        timer           = Executors.newSingleThreadScheduledExecutor();

        ProtocolLogger.logEvent("SND", "Message split into " + packets.length + " packets.", "info");
        for (int i = 0; i < packets.length; i++) {
            ProtocolLogger.logEvent("SND", "      [" + i + "] " + packets[i], "info");
        }
        ProtocolLogger.logEvent("SND",
            "Window Size = " + Config.WINDOW_SIZE +
            " | Timeout = " + Config.TIMEOUT_MS + "ms" +
            " | Loss = " + (int)(Config.LOSS_PROBABILITY * 100) + "%", "info");
    }

    public void start() throws Exception {
        Thread ackThread = new Thread(this::listenForAcks);
        ackThread.setDaemon(true);
        ackThread.start();

        while (!allAcked) {
            synchronized (lock) {
                // Send new packets that fit inside the window
                while (nextSeq < packets.length && nextSeq < base + Config.WINDOW_SIZE) {
                    sendPacket(nextSeq, false);
                    if (!timerRunning) startTimer();
                    nextSeq++;
                }
            }
            Thread.sleep(Config.SEND_DELAY_MS);
        }

        sendTermination();
        printStats();

        timer.shutdownNow();
        sendSocket.close();
        ackSocket.close();
    }

    // ── Send one packet by its absolute index ────────────────────────────
    private void sendPacket(int absIdx, boolean isRetransmit) throws Exception {
        int seqNum = absIdx % Config.MAX_SEQ_NUM;
        String data = packets[absIdx];          // ← always use absIdx directly

        Packet pkt = new Packet(seqNum, data);
        pkt = sim.maybeCorrupt(pkt);

        String label = "PKT(seq=" + seqNum + ", " + data + ")";

        if (sim.shouldDrop(label)) {
            totalDropped.incrementAndGet();
            return;
        }

        byte[] bytes = serialize(pkt);
        DatagramPacket dp = new DatagramPacket(bytes, bytes.length, receiverAddress, Config.RECEIVER_PORT);
        sendSocket.send(dp);

        totalSent.incrementAndGet();
        if (isRetransmit) totalRetx.incrementAndGet();

        String tag = isRetransmit ? "RETRANSMIT " : "Sent ";
        ProtocolLogger.logEvent("SND",
            tag + label +
            " | window=[" + (base % Config.MAX_SEQ_NUM) +
            ".." + ((Math.min(base + Config.WINDOW_SIZE, packets.length) - 1) % Config.MAX_SEQ_NUM) + "]",
            isRetransmit ? "warning" : "success");
    }

    // ── ACK listener thread ──────────────────────────────────────────────
    private void listenForAcks() {
        while (!allAcked) {
            try {
                byte[] buf = new byte[4096];
                DatagramPacket dp = new DatagramPacket(buf, buf.length);
                ackSocket.receive(dp);

                Packet ack = deserialize(dp.getData(), dp.getLength());
                if (ack == null) continue;

                if (ack.isNak()) {
                    ProtocolLogger.logEvent("SND",
                        "NAK(seq=" + ack.getSequenceNumber() + ") received -> retransmitting window", "warning");
                    synchronized (lock) { retransmitWindow(); }
                    continue;
                }

                if (ack.isAck()) {
                    int ackSeq = ack.getSequenceNumber();
                    ProtocolLogger.logEvent("SND", "ACK(seq=" + ackSeq + ") received", "success");

                    synchronized (lock) {
                        /*
                         * FIX: Walk from base up to nextSeq and find which absolute
                         * index this ACK corresponds to (modular match).
                         * Only advance base if the ACK is for a packet INSIDE the
                         * current window (prevents stale/duplicate ACKs from
                         * moving base backwards or past nextSeq).
                         */
                        boolean advanced = false;
                        for (int i = base; i < nextSeq; i++) {
                            if (i % Config.MAX_SEQ_NUM == ackSeq) {
                                // Cumulative ACK: everything up to and including i is done
                                base = i + 1;
                                advanced = true;
                                break;
                            }
                        }

                        if (!advanced) {
                            // Stale or duplicate ACK – ignore
                            ProtocolLogger.logEvent("SND",
                                "  Duplicate/stale ACK(seq=" + ackSeq + ") ignored", "info");
                            continue;
                        }

                        ProtocolLogger.logEvent("SND",
                            "  Window advanced -> base=" + (base % Config.MAX_SEQ_NUM), "info");

                        if (base >= packets.length) {
                            allAcked = true;
                            stopTimer();
                        } else if (base == nextSeq) {
                            // All in-flight packets ACKed, stop timer until new ones go out
                            stopTimer();
                        } else {
                            restartTimer();
                        }
                    }
                }

            } catch (Exception e) {
                if (!allAcked)
                    ProtocolLogger.logEvent("SND", "ACK socket error: " + e.getMessage(), "error");
            }
        }
    }

    // ── Timer helpers ────────────────────────────────────────────────────
    private void startTimer() {
        timerRunning = true;
        timerTask = timer.schedule(() -> {
            ProtocolLogger.logEvent("SND", "TIMEOUT! Retransmitting entire window...", "error");
            synchronized (lock) { retransmitWindow(); }
        }, Config.TIMEOUT_MS, TimeUnit.MILLISECONDS);
    }

    private void stopTimer() {
        if (timerTask != null) timerTask.cancel(false);
        timerRunning = false;
    }

    private void restartTimer() {
        stopTimer();
        startTimer();
    }

    // ── Retransmit all unacknowledged packets in the window ──────────────
    private void retransmitWindow() {
        int winEnd = Math.min(nextSeq, base + Config.WINDOW_SIZE);
        ProtocolLogger.logEvent("SND",
            "Retransmitting window [" + (base % Config.MAX_SEQ_NUM) +
            ".." + ((winEnd - 1) % Config.MAX_SEQ_NUM) + "]", "warning");
        try {
            for (int i = base; i < nextSeq; i++) {
                sendPacket(i, true);          // ← absIdx = i, no modulo confusion
                Thread.sleep(100);
            }
        } catch (Exception e) {
            ProtocolLogger.logEvent("SND", "Retransmit error: " + e.getMessage(), "error");
        }
        restartTimer();
    }

    // ── Send the special END packet after all data is ACKed ──────────────
    private void sendTermination() throws Exception {
        ProtocolLogger.logEvent("SND", "Sending END signal...", "info");
        Packet endPkt = new Packet(nextSeq % Config.MAX_SEQ_NUM, "__END__");
        byte[] bytes = serialize(endPkt);
        DatagramPacket dp = new DatagramPacket(bytes, bytes.length, receiverAddress, Config.RECEIVER_PORT);
        sendSocket.send(dp);
        Thread.sleep(500);
    }

    // ── Print transfer statistics ────────────────────────────────────────
    private void printStats() {
        ProtocolLogger.logEvent("SND", "─────────── Transfer Complete ───────────", "info");
        ProtocolLogger.logEvent("SND", "Total transmissions : " + totalSent.get(), "info");
        ProtocolLogger.logEvent("SND", "Retransmissions     : " + totalRetx.get(), "info");
        ProtocolLogger.logEvent("SND", "Dropped by sim      : " + totalDropped.get(), "info");
        ProtocolLogger.logEvent("SND", "Unique data packets : " + packets.length, "info");
    }

    // ── Serialization helpers ────────────────────────────────────────────
    private byte[] serialize(Packet pkt) throws Exception {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        ObjectOutputStream oos = new ObjectOutputStream(bos);
        oos.writeObject(pkt);
        oos.flush();
        return bos.toByteArray();
    }

    private Packet deserialize(byte[] data, int length) {
        try {
            ByteArrayInputStream bis = new ByteArrayInputStream(data, 0, length);
            ObjectInputStream ois = new ObjectInputStream(bis);
            return (Packet) ois.readObject();
        } catch (Exception e) {
            ProtocolLogger.logEvent("SND", "Deserialize error: " + e.getMessage(), "error");
            return null;
        }
    }
}