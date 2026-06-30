import java.io.*;
import java.net.*;

public class Receiver {

    private DatagramSocket socket;
    private InetAddress senderAddress;
    private NetworkSimulator sim;

    private int rcvBase = 0;
    private StringBuilder fullMessage = new StringBuilder();
    private volatile boolean running = true;

    public Receiver(NetworkSimulator simulator) throws Exception {
        socket        = new DatagramSocket(Config.RECEIVER_PORT);
        senderAddress = InetAddress.getByName(Config.HOST);
        sim           = simulator;

        ProtocolLogger.logEvent("RCV",
            "Receiver ready on port " + Config.RECEIVER_PORT +
            " | Expecting seq=" + rcvBase, "info");
    }

    public void start() {
        try {
            while (running) {
                byte[] buf = new byte[4096];
                DatagramPacket dp = new DatagramPacket(buf, buf.length);
                socket.receive(dp);

                Packet pkt = deserialize(dp.getData(), dp.getLength());
                if (pkt == null) continue;

                ProtocolLogger.logEvent("RCV", "Incoming: " + pkt, "info");

                // ── END signal ───────────────────────────────────────────
                if (!pkt.isAck() && !pkt.isNak() && "__END__".equals(pkt.getData())) {
                    ProtocolLogger.logEvent("RCV",
                        "Transfer complete! Full message: \"" + fullMessage.toString().trim() + "\"",
                        "success");
                    sendAck(pkt.getSequenceNumber());

                    // Reset state for next transfer
                    rcvBase     = 0;
                    fullMessage = new StringBuilder();
                    continue;
                }

                // ── Corruption check ─────────────────────────────────────
                if (pkt.isCorrupted()) {
                    ProtocolLogger.logEvent("RCV",
                        "Packet CORRUPTED! Sending NAK for seq=" + pkt.getSequenceNumber(),
                        "error");
                    sendNak(pkt.getSequenceNumber());
                    // Do NOT update rcvBase; wait for retransmission
                    continue;
                }

                int pktSeq = pkt.getSequenceNumber();

                // ── In-order packet ──────────────────────────────────────
                if (pktSeq == rcvBase % Config.MAX_SEQ_NUM) {
                    fullMessage.append(pkt.getData()).append(" ");
                    ProtocolLogger.logEvent("RCV",
                        "Accepted seq=" + pktSeq + " | data=\"" + pkt.getData() + "\"",
                        "success");
                    rcvBase++;
                    sendAck(pktSeq);

                } else {
                    // ── Out-of-order / duplicate ─────────────────────────
                    // In GBN the receiver discards and re-ACKs the last
                    // successfully received in-order packet.
                    int lastGoodSeq = (rcvBase - 1 + Config.MAX_SEQ_NUM) % Config.MAX_SEQ_NUM;
                    ProtocolLogger.logEvent("RCV",
                        "Out-of-order/duplicate seq=" + pktSeq +
                        " | expected=" + (rcvBase % Config.MAX_SEQ_NUM) +
                        " | Re-ACK seq=" + lastGoodSeq,
                        "warning");
                    // Only send re-ACK if we have received at least one packet
                    if (rcvBase > 0) {
                        sendAck(lastGoodSeq);
                    }
                    // else: receiver hasn't accepted anything yet; just discard
                }
            }
        } catch (Exception e) {
            if (running) {
                ProtocolLogger.logEvent("RCV", "Error in receiver loop: " + e.getMessage(), "error");
            }
        } finally {
            if (socket != null && !socket.isClosed()) {
                socket.close();
            }
        }
    }

    public void stop() {
        running = false;
        if (socket != null && !socket.isClosed()) {
            socket.close();
        }
    }

    // ── Send ACK ─────────────────────────────────────────────────────────
    private void sendAck(int seqNum) throws Exception {
        Packet ackPkt = new Packet(seqNum, true, false);
        String label  = "ACK(seq=" + seqNum + ")";

        if (sim.shouldDrop(label)) return;

        byte[] data = serialize(ackPkt);
        DatagramPacket dp = new DatagramPacket(data, data.length, senderAddress, Config.SENDER_PORT);
        socket.send(dp);
        ProtocolLogger.logEvent("RCV", "Sent " + label, "info");
    }

    // ── Send NAK ─────────────────────────────────────────────────────────
    private void sendNak(int seqNum) throws Exception {
        Packet nakPkt = new Packet(seqNum, false, true);
        String label  = "NAK(seq=" + seqNum + ")";

        if (sim.shouldDrop(label)) return;

        byte[] data = serialize(nakPkt);
        DatagramPacket dp = new DatagramPacket(data, data.length, senderAddress, Config.SENDER_PORT);
        socket.send(dp);
        ProtocolLogger.logEvent("RCV", "Sent " + label, "warning");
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
            ProtocolLogger.logEvent("RCV", "Failed to deserialize packet.", "error");
            return null;
        }
    }
}