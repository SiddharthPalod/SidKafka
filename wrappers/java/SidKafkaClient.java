import java.io.*;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * Single-file zero-dependency Java drop-in wrapper for SidKafka (:9092).
 */
public class SidKafkaClient implements AutoCloseable {

    private static final byte SK_MSG_PRODUCE = 0x01;
    private static final byte SK_MSG_FETCH = 0x02;
    private static final byte SK_MSG_CREATE_TOPIC = 0x04;
    private static final byte SK_MSG_PRODUCE_BATCH = 0x07;
    private static final byte SK_MSG_JOIN_GROUP = 0x08;
    private static final byte SK_MSG_LEAVE_GROUP = 0x09;
    private static final byte SK_MSG_COMMIT_OFFSET = 0x0A;
    private static final byte SK_MSG_FETCH_OFFSET = 0x0B;
    private static final byte SK_MSG_API_VERSIONS = 0x0C;
    private static final byte SK_MSG_AUTH = 0x0D;
    private static final byte SK_MSG_ERROR_RESPONSE = 0x7F;

    public static class Message {
        public final String topic;
        public final int partition;
        public final long offset;
        public final byte[] value;

        public Message(String topic, int partition, long offset, byte[] value) {
            this.topic = topic;
            this.partition = partition;
            this.offset = offset;
            this.value = value;
        }
    }

    private final Socket socket;
    private final DataInputStream in;
    private final DataOutputStream out;
    private final String namespace;

    private SidKafkaClient(String host, int port, String token, String namespace, int timeoutMs) throws IOException {
        this.namespace = (namespace == null) ? "" : namespace.replaceAll("^/+|/+$", "");
        this.socket = new Socket();
        this.socket.connect(new InetSocketAddress(host, port), timeoutMs);
        this.socket.setSoTimeout(timeoutMs);
        this.socket.setTcpNoDelay(true);
        this.in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
        this.out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));

        if (token != null && !token.isEmpty()) {
            ByteArrayOutputStream buf = new ByteArrayOutputStream();
            DataOutputStream req = new DataOutputStream(buf);
            req.writeByte(SK_MSG_AUTH);
            writeStr(req, token);
            DataInputStream resp = rpc(buf.toByteArray());
            resp.readByte();
            int err = resp.readInt();
            String msg = readStr(resp);
            if (err != 0) {
                close();
                throw new IOException("SidKafka auth failed: " + msg);
            }
        }
    }

    public static SidKafkaClient connect(String uriStr) throws IOException {
        if (!uriStr.contains("://")) uriStr = "sidkafka://" + uriStr;
        URI uri = URI.create(uriStr);
        String host = (uri.getHost() != null) ? uri.getHost() : "127.0.0.1";
        int port = (uri.getPort() > 0) ? uri.getPort() : 9092;
        String token = "";
        if (uri.getRawUserInfo() != null && !uri.getRawUserInfo().isEmpty()) {
            String ui = uri.getRawUserInfo();
            int colon = ui.indexOf(':');
            token = URLDecoder.decode(colon >= 0 ? ui.substring(colon + 1) : ui, StandardCharsets.UTF_8);
        }
        String ns = (uri.getPath() != null) ? uri.getPath().replaceAll("^/+|/+$", "") : "";
        return new SidKafkaClient(host, port, token, ns, 5000);
    }

    private String fullTopic(String topic) {
        if (!namespace.isEmpty() && !topic.startsWith(namespace + ".")) {
            return namespace + "." + topic;
        }
        return topic;
    }

    public void createTopic(String topic, int partitions, int replicationFactor) throws IOException {
        ByteArrayOutputStream buf = new ByteArrayOutputStream();
        DataOutputStream req = new DataOutputStream(buf);
        req.writeByte(SK_MSG_CREATE_TOPIC);
        writeStr(req, fullTopic(topic));
        req.writeInt(partitions);
        req.writeShort(replicationFactor);
        DataInputStream resp = rpc(buf.toByteArray());
        resp.readByte();
        int err = resp.readInt();
        String msg = readStr(resp);
        if (err != 0) throw new IOException("createTopic failed: " + msg);
    }

    public long produce(String topic, byte[] value, int partition) throws IOException {
        ByteArrayOutputStream buf = new ByteArrayOutputStream();
        DataOutputStream req = new DataOutputStream(buf);
        req.writeByte(SK_MSG_PRODUCE);
        writeStr(req, fullTopic(topic));
        req.writeInt(partition);
        req.writeInt(value.length);
        req.write(value);
        DataInputStream resp = rpc(buf.toByteArray());
        resp.readByte();
        long offset = resp.readLong();
        int err = resp.readInt();
        String msg = readStr(resp);
        if (err != 0) throw new IOException("produce failed: " + msg);
        return offset;
    }

    public List<Message> fetch(String topic, int partition, long offset, int maxBytes) throws IOException {
        String t = fullTopic(topic);
        ByteArrayOutputStream buf = new ByteArrayOutputStream();
        DataOutputStream req = new DataOutputStream(buf);
        req.writeByte(SK_MSG_FETCH);
        writeStr(req, t);
        req.writeInt(partition);
        req.writeLong(offset);
        req.writeInt(maxBytes);
        DataInputStream resp = rpc(buf.toByteArray());
        resp.readByte();
        int err = resp.readInt();
        String msg = readStr(resp);
        if (err != 0) throw new IOException("fetch failed: " + msg);
        int count = resp.readInt();
        if (count < 0) throw new IOException("Malformed fetch count: " + count);
        List<Message> list = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            long moff = resp.readLong();
            int len = resp.readInt();
            byte[] data = new byte[len];
            resp.readFully(data);
            list.add(new Message(t, partition, moff, data));
        }
        return list;
    }

    public long produceBatch(String topic, List<byte[]> values, int partition) throws IOException {
        if (values == null || values.isEmpty()) throw new IllegalArgumentException("values must not be empty");
        ByteArrayOutputStream buf = new ByteArrayOutputStream();
        DataOutputStream req = new DataOutputStream(buf);
        req.writeByte(SK_MSG_PRODUCE_BATCH);
        writeStr(req, fullTopic(topic));
        req.writeInt(partition);
        req.writeInt(values.size());
        for (byte[] v : values) {
            req.writeInt(v.length);
            req.write(v);
        }
        DataInputStream resp = rpc(buf.toByteArray());
        resp.readByte();
        long offset = resp.readLong();
        int err = resp.readInt();
        String msg = readStr(resp);
        if (err != 0) throw new IOException("produceBatch failed: " + msg);
        return offset;
    }

    public int[] joinGroup(String group, String memberId, String topic) throws IOException {
        ByteArrayOutputStream buf = new ByteArrayOutputStream();
        DataOutputStream req = new DataOutputStream(buf);
        req.writeByte(SK_MSG_JOIN_GROUP);
        writeStr(req, group);
        writeStr(req, memberId);
        writeStr(req, fullTopic(topic));
        DataInputStream resp = rpc(buf.toByteArray());
        resp.readByte();
        int err = resp.readInt();
        String msg = readStr(resp);
        if (err != 0) throw new IOException("joinGroup failed: " + msg);
        int count = resp.readInt();
        int[] parts = new int[Math.max(0, count)];
        for (int i = 0; i < parts.length; i++) parts[i] = resp.readInt();
        return parts;
    }

    public void leaveGroup(String group, String memberId) throws IOException {
        ByteArrayOutputStream buf = new ByteArrayOutputStream();
        DataOutputStream req = new DataOutputStream(buf);
        req.writeByte(SK_MSG_LEAVE_GROUP);
        writeStr(req, group);
        writeStr(req, memberId);
        DataInputStream resp = rpc(buf.toByteArray());
        resp.readByte();
        int err = resp.readInt();
        String msg = readStr(resp);
        if (err != 0) throw new IOException("leaveGroup failed: " + msg);
    }

    public int[] apiVersions() throws IOException {
        DataInputStream resp = rpc(new byte[]{SK_MSG_API_VERSIONS});
        resp.readByte();
        return new int[]{resp.readUnsignedShort(), resp.readUnsignedShort(), resp.readUnsignedByte()};
    }

    public void commitOffset(String group, String topic, int partition, long offset) throws IOException {
        ByteArrayOutputStream buf = new ByteArrayOutputStream();
        DataOutputStream req = new DataOutputStream(buf);
        req.writeByte(SK_MSG_COMMIT_OFFSET);
        writeStr(req, group);
        writeStr(req, fullTopic(topic));
        req.writeInt(partition);
        req.writeLong(offset);
        DataInputStream resp = rpc(buf.toByteArray());
        resp.readByte();
        int err = resp.readInt();
        String msg = readStr(resp);
        if (err != 0) throw new IOException("commitOffset failed: " + msg);
    }

    public long fetchOffset(String group, String topic, int partition) throws IOException {
        ByteArrayOutputStream buf = new ByteArrayOutputStream();
        DataOutputStream req = new DataOutputStream(buf);
        req.writeByte(SK_MSG_FETCH_OFFSET);
        writeStr(req, group);
        writeStr(req, fullTopic(topic));
        req.writeInt(partition);
        DataInputStream resp = rpc(buf.toByteArray());
        resp.readByte();
        long off = resp.readLong();
        int err = resp.readInt();
        readStr(resp);
        return (err == 0 && off >= 0) ? off : 0;
    }

    private synchronized DataInputStream rpc(byte[] payload) throws IOException {
        out.writeInt(payload.length);
        out.write(payload);
        out.flush();
        int rlen = in.readInt();
        byte[] rbuf = new byte[rlen];
        in.readFully(rbuf);
        DataInputStream dis = new DataInputStream(new ByteArrayInputStream(rbuf));
        dis.mark(1);
        byte op = dis.readByte();
        if (op == SK_MSG_ERROR_RESPONSE) {
            dis.readInt();
            throw new IOException("SidKafka broker error: " + readStr(dis));
        }
        dis.reset();
        return dis;
    }

    private static void writeStr(DataOutputStream dos, String s) throws IOException {
        byte[] b = s.getBytes(StandardCharsets.UTF_8);
        dos.writeShort(b.length);
        dos.write(b);
    }

    private static String readStr(DataInputStream dis) throws IOException {
        int n = dis.readUnsignedShort();
        byte[] b = new byte[n];
        dis.readFully(b);
        return new String(b, StandardCharsets.UTF_8);
    }

    @Override
    public void close() throws IOException {
        socket.close();
    }
}
