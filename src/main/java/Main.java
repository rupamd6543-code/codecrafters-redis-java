import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.concurrent.atomic.AtomicLong;

public class Main {
  private static class Entry {
    final byte[] rawBytes;
    final long expiresAt; // -1 means no expiry

    Entry(String value, long expiresAt) {
      this.rawBytes = value.getBytes(StandardCharsets.UTF_8);
      this.expiresAt = expiresAt;
    }

    Entry(byte[] rawBytes, long expiresAt) {
      this.rawBytes = rawBytes;
      this.expiresAt = expiresAt;
    }

    String asString() {
      return new String(rawBytes, StandardCharsets.UTF_8);
    }
  }

  private static class StreamEntry {
    final long ms;
    final long seq;
    final String id;
    final Map<String, String> fields;

    StreamEntry(long ms, long seq, Map<String, String> fields) {
      this.ms = ms;
      this.seq = seq;
      this.id = ms + "-" + seq;
      this.fields = fields;
    }
  }

  private static class StreamData {
    final List<StreamEntry> entries = new ArrayList<>();
    long lastMs = -1;
    long lastSeq = -1;
  }

  private static class ZSetEntry implements Comparable<ZSetEntry> {
    final String member;
    final double score;

    ZSetEntry(String member, double score) {
      this.member = member;
      this.score = score;
    }

    @Override
    public int compareTo(ZSetEntry other) {
      int cmp = Double.compare(this.score, other.score);
      if (cmp != 0) {
        return cmp;
      }
      return this.member.compareTo(other.member);
    }
  }

  private static class SortedSetData {
    final Map<String, Double> scores = new HashMap<>();
    final TreeSet<ZSetEntry> entries = new TreeSet<>();
  }

  private static class GeoMatch {
    final String member;
    final double dist;

    GeoMatch(String member, double dist) {
      this.member = member;
      this.dist = dist;
    }
  }

  private static class AclUser {
    final String username;
    boolean nopass;
    final List<String> passwords = new ArrayList<>();

    AclUser(String username, boolean nopass) {
      this.username = username;
      this.nopass = nopass;
    }
  }

  private static class ReplicaInfo {
    final OutputStream out;
    volatile long ackOffset = 0;

    ReplicaInfo(OutputStream out) {
      this.out = out;
    }
  }

  private static class CountingInputStream extends InputStream {
    private final InputStream in;
    private long bytesRead = 0;

    CountingInputStream(InputStream in) {
      this.in = in;
    }

    @Override
    public int read() throws IOException {
      int b = in.read();
      if (b != -1) {
        bytesRead++;
      }
      return b;
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
      int n = in.read(b, off, len);
      if (n != -1) {
        bytesRead += n;
      }
      return n;
    }

    long getBytesRead() {
      return bytesRead;
    }
  }

  private static final double GEO_MIN_LAT = -85.05112878;
  private static final double GEO_MAX_LAT = 85.05112878;
  private static final double GEO_MIN_LON = -180.0;
  private static final double GEO_MAX_LON = 180.0;
  private static final double GEO_EARTH_RADIUS_METERS = 6372797.560856;

  private static final Map<String, Entry> store = new ConcurrentHashMap<>();
  private static final Map<String, List<String>> listStore = new ConcurrentHashMap<>();
  private static final Map<String, StreamData> streamStore = new ConcurrentHashMap<>();
  private static final Map<String, SortedSetData> zsetStore = new ConcurrentHashMap<>();
  private static final Map<String, Long> keyVersions = new ConcurrentHashMap<>();
  private static final Map<String, Set<OutputStream>> pubsubChannels = new ConcurrentHashMap<>();
  private static final Map<String, AclUser> aclUsers = new ConcurrentHashMap<>();
  private static final Object listLock = new Object();
  private static final Object streamLock = new Object();
  private static final Object zsetLock = new Object();

  static {
    aclUsers.put("default", new AclUser("default", true));
  }

  private static int port = 6379;
  private static String rdbDir = System.getProperty("user.dir");
  private static String rdbFilename = "dump.rdb";

  private static String appendOnly = "no";
  private static String appendDirname = "appendonlydir";
  private static String appendFilename = "appendonly.aof";
  private static String appendFsync = "everysec";
  private static OutputStream aofOut = null;
  private static final Object aofLock = new Object();

  private static boolean isReplica = false;
  private static String masterHost = null;
  private static int masterPort = -1;
  private static final String masterReplId = "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeab";
  private static final AtomicLong masterReplOffset = new AtomicLong(0);
  private static final List<ReplicaInfo> replicas = new CopyOnWriteArrayList<>();
  private static final Object ackLock = new Object();

  private static final byte[] EMPTY_RDB =
      Base64.getDecoder()
          .decode(
              "UkVESVMwMDEx+glyZWRpcy12ZXIFNy4yLjD6CnJlZGlzLWJpdHPAQPoFY3RpbWXCbQi8ZfoIdXNlZC1tZW3CsMQQAPoIYW9mLWJhc2XAAP/wbjv+wP9aog==");

  private static long getKeyVersion(String key) {
    return keyVersions.getOrDefault(key, 0L);
  }

  private static void bumpKeyVersion(String key) {
    keyVersions.merge(key, 1L, Long::sum);
  }

  private static String sha256Hex(String input) {
    try {
      MessageDigest md = MessageDigest.getInstance("SHA-256");
      byte[] hash = md.digest(input.getBytes(StandardCharsets.UTF_8));
      StringBuilder sb = new StringBuilder(hash.length * 2);
      for (byte b : hash) {
        sb.append(String.format("%02x", b & 0xFF));
      }
      return sb.toString();
    } catch (NoSuchAlgorithmException e) {
      throw new RuntimeException(e);
    }
  }

  public static void main(String[] args) {
    for (int i = 0; i < args.length; i++) {
      if (args[i].equals("--port") && i + 1 < args.length) {
        port = Integer.parseInt(args[++i]);
      } else if (args[i].equals("--dir") && i + 1 < args.length) {
        rdbDir = args[++i];
      } else if (args[i].equals("--dbfilename") && i + 1 < args.length) {
        rdbFilename = args[++i];
      } else if (args[i].equals("--appendonly") && i + 1 < args.length) {
        appendOnly = args[++i];
      } else if (args[i].equals("--appenddirname") && i + 1 < args.length) {
        appendDirname = args[++i];
      } else if (args[i].equals("--appendfilename") && i + 1 < args.length) {
        appendFilename = args[++i];
      } else if (args[i].equals("--appendfsync") && i + 1 < args.length) {
        appendFsync = args[++i];
      } else if (args[i].equals("--replicaof") && i + 1 < args.length) {
        isReplica = true;
        String arg = args[++i];
        if (arg.contains(" ")) {
          String[] parts = arg.trim().split("\\s+");
          masterHost = parts[0];
          masterPort = Integer.parseInt(parts[1]);
        } else if (i + 1 < args.length) {
          masterHost = arg;
          masterPort = Integer.parseInt(args[++i]);
        }
      }
    }

    loadRdbFile();
    initAof();

    if (isReplica) {
      new Thread(Main::connectToMaster).start();
    }

    try (ServerSocket serverSocket = new ServerSocket(port)) {
      serverSocket.setReuseAddress(true);

      while (true) {
        Socket clientSocket = serverSocket.accept();
        new Thread(() -> handleClient(clientSocket)).start();
      }
    } catch (IOException e) {
      System.out.println("IOException: " + e.getMessage());
    }
  }

  private static void initAof() {
    if (!appendOnly.equalsIgnoreCase("yes")) {
      return;
    }

    try {
      Path aofDir =
          rdbDir.isEmpty() ? Paths.get(appendDirname) : Paths.get(rdbDir, appendDirname);
      Files.createDirectories(aofDir);

      Path manifestPath = aofDir.resolve(appendFilename + ".manifest");
      String activeIncrFilename = appendFilename + ".1.incr.aof";

      if (Files.exists(manifestPath)) {
        List<String> lines = Files.readAllLines(manifestPath, StandardCharsets.UTF_8);
        ByteArrayOutputStream sink = new ByteArrayOutputStream();
        for (String line : lines) {
          String trimmed = line.trim();
          if (trimmed.isEmpty()) {
            continue;
          }
          String[] parts = trimmed.split("\\s+");
          if (parts.length >= 6 && parts[0].equals("file")) {
            String fileName = parts[1];
            String fileType = parts[5];
            if (fileType.equals("i") || fileType.equals("b")) {
              Path partPath = aofDir.resolve(fileName);
              if (Files.exists(partPath)) {
                replayAofFile(partPath, sink);
              }
              if (fileType.equals("i")) {
                activeIncrFilename = fileName;
              }
            }
          }
        }
      } else {
        Path incrPath = aofDir.resolve(activeIncrFilename);
        if (!Files.exists(incrPath)) {
          Files.createFile(incrPath);
        }
        String manifestContent = "file " + activeIncrFilename + " seq 1 type i\n";
        Files.writeString(manifestPath, manifestContent, StandardCharsets.UTF_8);
      }

      Path activeIncrPath = aofDir.resolve(activeIncrFilename);
      if (!Files.exists(activeIncrPath)) {
        Files.createFile(activeIncrPath);
      }
      aofOut = new FileOutputStream(activeIncrPath.toFile(), true);
    } catch (IOException e) {
      System.out.println("Failed to initialize AOF: " + e.getMessage());
    }
  }

  private static void replayAofFile(Path path, ByteArrayOutputStream sink) {
    try (InputStream in = new BufferedInputStream(Files.newInputStream(path))) {
      while (true) {
        List<String> cmdArgs = readRespCommand(in);
        if (cmdArgs == null) {
          break;
        }
        if (cmdArgs.isEmpty()) {
          continue;
        }
        sink.reset();
        executeCommand(cmdArgs, sink, false, false);
      }
    } catch (IOException e) {
      System.out.println("Failed to replay AOF file " + path + ": " + e.getMessage());
    }
  }

  private static void appendToAof(List<String> cmdArgs) {
    if (aofOut == null) {
      return;
    }
    byte[] respBytes = encodeStringArray(cmdArgs);
    synchronized (aofLock) {
      try {
        aofOut.write(respBytes);
        aofOut.flush();
      } catch (IOException e) {
        System.out.println("Failed to write to AOF: " + e.getMessage());
      }
    }
  }

  private static void loadRdbFile() {
    if (rdbDir.isEmpty() || rdbFilename.isEmpty()) {
      return;
    }
    Path path = Paths.get(rdbDir, rdbFilename);
    if (!Files.exists(path)) {
      return;
    }

    try (InputStream in = new BufferedInputStream(Files.newInputStream(path))) {
      byte[] header = readExactBytes(in, 9);
      if (header == null || !new String(header, 0, 5, StandardCharsets.UTF_8).equals("REDIS")) {
        return;
      }

      long pendingExpiryMs = -1;
      while (true) {
        int opcode = in.read();
        if (opcode == -1 || opcode == 0xFF) {
          break;
        }
        if (opcode == 0xFA) {
          readRdbString(in);
          readRdbString(in);
        } else if (opcode == 0xFE) {
          readRdbLength(in);
        } else if (opcode == 0xFB) {
          readRdbLength(in);
          readRdbLength(in);
        } else if (opcode == 0xFD) {
          long sec = readUInt32LE(in);
          pendingExpiryMs = sec * 1000L;
        } else if (opcode == 0xFC) {
          pendingExpiryMs = readInt64LE(in);
        } else if (opcode == 0x00) {
          String key = readRdbString(in);
          String value = readRdbString(in);
          if (pendingExpiryMs == -1 || System.currentTimeMillis() <= pendingExpiryMs) {
            store.put(key, new Entry(value, pendingExpiryMs));
          }
          pendingExpiryMs = -1;
        } else {
          break;
        }
      }
    } catch (IOException e) {
      System.out.println("Failed to load RDB file: " + e.getMessage());
    }
  }

  private static long[] readRdbLength(InputStream in) throws IOException {
    int first = in.read();
    if (first == -1) {
      throw new IOException("Unexpected EOF reading RDB length");
    }
    int type = (first & 0xC0) >> 6;
    if (type == 0) {
      return new long[] {0, first & 0x3F};
    } else if (type == 1) {
      int second = in.read();
      if (second == -1) throw new IOException("Unexpected EOF");
      return new long[] {0, ((first & 0x3F) << 8) | second};
    } else if (type == 2) {
      if ((first & 0x3F) == 0) {
        long val =
            ((long) (in.read() & 0xFF) << 24)
                | ((long) (in.read() & 0xFF) << 16)
                | ((long) (in.read() & 0xFF) << 8)
                | ((long) (in.read() & 0xFF));
        return new long[] {0, val};
      } else {
        long val = 0;
        for (int i = 0; i < 8; i++) {
          val = (val << 8) | (in.read() & 0xFFL);
        }
        return new long[] {0, val};
      }
    } else {
      return new long[] {1, first & 0x3F};
    }
  }

  private static String readRdbString(InputStream in) throws IOException {
    long[] lenInfo = readRdbLength(in);
    if (lenInfo[0] == 0) {
      int len = (int) lenInfo[1];
      byte[] bytes = readExactBytes(in, len);
      if (bytes == null) {
        throw new IOException("Unexpected EOF reading RDB string");
      }
      return new String(bytes, StandardCharsets.UTF_8);
    } else {
      int encType = (int) lenInfo[1];
      if (encType == 0) {
        byte val = (byte) in.read();
        return String.valueOf(val);
      } else if (encType == 1) {
        int b0 = in.read() & 0xFF;
        int b1 = in.read() & 0xFF;
        short val = (short) (b0 | (b1 << 8));
        return String.valueOf(val);
      } else if (encType == 2) {
        int b0 = in.read() & 0xFF;
        int b1 = in.read() & 0xFF;
        int b2 = in.read() & 0xFF;
        int b3 = in.read() & 0xFF;
        int val = b0 | (b1 << 8) | (b2 << 16) | (b3 << 24);
        return String.valueOf(val);
      } else {
        throw new IOException("Unsupported RDB special string encoding: " + encType);
      }
    }
  }

  private static long readUInt32LE(InputStream in) throws IOException {
    long b0 = in.read() & 0xFFL;
    long b1 = in.read() & 0xFFL;
    long b2 = in.read() & 0xFFL;
    long b3 = in.read() & 0xFFL;
    return b0 | (b1 << 8) | (b2 << 16) | (b3 << 24);
  }

  private static long readInt64LE(InputStream in) throws IOException {
    long val = 0;
    for (int i = 0; i < 8; i++) {
      val |= ((long) (in.read() & 0xFF)) << (8 * i);
    }
    return val;
  }

  private static void connectToMaster() {
    try (Socket masterSocket = new Socket(masterHost, masterPort);
        InputStream rawIn = masterSocket.getInputStream();
        OutputStream masterOut = masterSocket.getOutputStream()) {

      writeStringArray(masterOut, List.of("PING"));
      masterOut.flush();
      readLine(rawIn);

      writeStringArray(masterOut, List.of("REPLCONF", "listening-port", String.valueOf(port)));
      masterOut.flush();
      readLine(rawIn);

      writeStringArray(masterOut, List.of("REPLCONF", "capa", "psync2"));
      masterOut.flush();
      readLine(rawIn);

      writeStringArray(masterOut, List.of("PSYNC", "?", "-1"));
      masterOut.flush();
      readLine(rawIn);

      String rdbHeader = readLine(rawIn);
      if (rdbHeader != null && rdbHeader.startsWith("$")) {
        int rdbLen = Integer.parseInt(rdbHeader.substring(1));
        readExactBytes(rawIn, rdbLen);
      }

      CountingInputStream countingIn = new CountingInputStream(rawIn);
      long replicaOffset = 0;
      OutputStream sink = new ByteArrayOutputStream();

      while (true) {
        long before = countingIn.getBytesRead();
        List<String> cmdArgs = readRespCommand(countingIn);
        if (cmdArgs == null) {
          break;
        }
        long cmdByteLength = countingIn.getBytesRead() - before;
        if (cmdArgs.isEmpty()) {
          continue;
        }

        String command = cmdArgs.get(0).toUpperCase();
        if (command.equals("REPLCONF")
            && cmdArgs.size() >= 2
            && cmdArgs.get(1).equalsIgnoreCase("GETACK")) {
          writeStringArray(
              masterOut, List.of("REPLCONF", "ACK", String.valueOf(replicaOffset)));
          masterOut.flush();
        } else {
          ((ByteArrayOutputStream) sink).reset();
          executeCommand(cmdArgs, sink, false, true);
        }

        replicaOffset += cmdByteLength;
      }
    } catch (IOException e) {
      System.out.println("Master connection error: " + e.getMessage());
    }
  }

  private static void handleClient(Socket clientSocket) {
    ReplicaInfo thisReplica = null;
    Set<String> subscribedChannels = new LinkedHashSet<>();
    OutputStream clientOutRef = null;

    AclUser defaultUser = aclUsers.get("default");
    boolean authenticated = (defaultUser != null && defaultUser.nopass);
    String currentUsername = authenticated ? "default" : null;

    try (clientSocket;
        InputStream in = clientSocket.getInputStream();
        OutputStream out = clientSocket.getOutputStream()) {
      clientOutRef = out;

      boolean inTransaction = false;
      List<List<String>> txQueue = new ArrayList<>();
      Map<String, Long> watchedKeys = new HashMap<>();

      while (true) {
        List<String> cmdArgs = readRespCommand(in);
        if (cmdArgs == null) {
          break;
        }
        if (cmdArgs.isEmpty()) {
          continue;
        }

        String command = cmdArgs.get(0).toUpperCase();

        if (command.equals("AUTH")) {
          String targetUser;
          String password;
          if (cmdArgs.size() == 2) {
            targetUser = "default";
            password = cmdArgs.get(1);
          } else if (cmdArgs.size() >= 3) {
            targetUser = cmdArgs.get(1);
            password = cmdArgs.get(2);
          } else {
            writeError(out, "ERR wrong number of arguments for 'auth' command");
            out.flush();
            continue;
          }

          AclUser user = aclUsers.get(targetUser);
          boolean valid = false;
          if (user != null) {
            synchronized (user) {
              if (user.nopass || user.passwords.contains(sha256Hex(password))) {
                valid = true;
              }
            }
          }

          if (valid) {
            authenticated = true;
            currentUsername = targetUser;
            writeSimpleString(out, "OK");
          } else {
            writeError(out, "WRONGPASS invalid username-password pair or user is disabled.");
          }
          out.flush();
          continue;
        }

        if (!authenticated) {
          if (command.equals("QUIT")) {
            writeSimpleString(out, "OK");
            out.flush();
            break;
          }
          writeError(out, "NOAUTH Authentication required.");
          out.flush();
          continue;
        }

        if (command.equals("ACL") && cmdArgs.size() >= 2) {
          String sub = cmdArgs.get(1).toUpperCase();
          if (sub.equals("WHOAMI")) {
            writeBulkString(out, currentUsername != null ? currentUsername : "default");
          } else if (sub.equals("GETUSER") && cmdArgs.size() >= 3) {
            AclUser user = aclUsers.get(cmdArgs.get(2));
            if (user == null) {
              out.write("$-1\r\n".getBytes(StandardCharsets.UTF_8));
            } else {
              synchronized (user) {
                out.write("*4\r\n".getBytes(StandardCharsets.UTF_8));
                writeBulkString(out, "flags");
                if (user.nopass) {
                  writeStringArray(out, List.of("nopass"));
                } else {
                  writeStringArray(out, Collections.emptyList());
                }
                writeBulkString(out, "passwords");
                writeStringArray(out, user.passwords);
              }
            }
          } else if (sub.equals("SETUSER") && cmdArgs.size() >= 3) {
            String targetUser = cmdArgs.get(2);
            AclUser user = aclUsers.computeIfAbsent(targetUser, k -> new AclUser(k, false));
            synchronized (user) {
              for (int i = 3; i < cmdArgs.size(); i++) {
                String rule = cmdArgs.get(i);
                if (rule.startsWith(">")) {
                  String hash = sha256Hex(rule.substring(1));
                  if (!user.passwords.contains(hash)) {
                    user.passwords.add(hash);
                  }
                  user.nopass = false;
                } else if (rule.startsWith("<")) {
                  String hash = sha256Hex(rule.substring(1));
                  user.passwords.remove(hash);
                } else if (rule.equalsIgnoreCase("nopass")) {
                  user.nopass = true;
                  user.passwords.clear();
                } else if (rule.equalsIgnoreCase("resetpass")) {
                  user.passwords.clear();
                  user.nopass = false;
                }
              }
            }
            writeSimpleString(out, "OK");
          } else {
            writeError(out, "ERR Unknown subcommand or wrong number of arguments for 'acl'");
          }
          out.flush();
          continue;
        }

        if (command.equals("SUBSCRIBE")) {
          synchronized (out) {
            for (int i = 1; i < cmdArgs.size(); i++) {
              String ch = cmdArgs.get(i);
              subscribedChannels.add(ch);
              pubsubChannels.computeIfAbsent(ch, k -> new CopyOnWriteArraySet<>()).add(out);
              out.write("*3\r\n".getBytes(StandardCharsets.UTF_8));
              writeBulkString(out, "subscribe");
              writeBulkString(out, ch);
              out.write((":" + subscribedChannels.size() + "\r\n").getBytes(StandardCharsets.UTF_8));
            }
            out.flush();
          }
          continue;
        }

        if (command.equals("UNSUBSCRIBE")) {
          synchronized (out) {
            if (cmdArgs.size() == 1) {
              if (subscribedChannels.isEmpty()) {
                out.write("*3\r\n".getBytes(StandardCharsets.UTF_8));
                writeBulkString(out, "unsubscribe");
                out.write("$-1\r\n".getBytes(StandardCharsets.UTF_8));
                out.write(":0\r\n".getBytes(StandardCharsets.UTF_8));
              } else {
                List<String> channelsToRemove = new ArrayList<>(subscribedChannels);
                for (String ch : channelsToRemove) {
                  subscribedChannels.remove(ch);
                  Set<OutputStream> subs = pubsubChannels.get(ch);
                  if (subs != null) {
                    subs.remove(out);
                  }
                  out.write("*3\r\n".getBytes(StandardCharsets.UTF_8));
                  writeBulkString(out, "unsubscribe");
                  writeBulkString(out, ch);
                  out.write(
                      (":" + subscribedChannels.size() + "\r\n").getBytes(StandardCharsets.UTF_8));
                }
              }
            } else {
              for (int i = 1; i < cmdArgs.size(); i++) {
                String ch = cmdArgs.get(i);
                subscribedChannels.remove(ch);
                Set<OutputStream> subs = pubsubChannels.get(ch);
                if (subs != null) {
                  subs.remove(out);
                }
                out.write("*3\r\n".getBytes(StandardCharsets.UTF_8));
                writeBulkString(out, "unsubscribe");
                writeBulkString(out, ch);
                out.write(
                    (":" + subscribedChannels.size() + "\r\n").getBytes(StandardCharsets.UTF_8));
              }
            }
            out.flush();
          }
          continue;
        }

        if (!subscribedChannels.isEmpty()) {
          synchronized (out) {
            if (command.equals("PING")) {
              String msg = cmdArgs.size() >= 2 ? cmdArgs.get(1) : "";
              writeStringArray(out, List.of("pong", msg));
            } else if (command.equals("QUIT")) {
              writeSimpleString(out, "OK");
              out.flush();
              break;
            } else if (!command.equals("PSUBSCRIBE")
                && !command.equals("PUNSUBSCRIBE")
                && !command.equals("RESET")) {
              writeError(
                  out,
                  "ERR Can't execute '"
                      + cmdArgs.get(0).toLowerCase()
                      + "': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context");
            }
            out.flush();
          }
          continue;
        }

        if (command.equals("REPLCONF")) {
          if (cmdArgs.size() >= 3 && cmdArgs.get(1).equalsIgnoreCase("ACK")) {
            if (thisReplica != null) {
              thisReplica.ackOffset = Long.parseLong(cmdArgs.get(2));
              synchronized (ackLock) {
                ackLock.notifyAll();
              }
            }
          } else {
            writeSimpleString(out, "OK");
            out.flush();
          }
          continue;
        }

        if (command.equals("PSYNC")) {
          writeSimpleString(out, "FULLRESYNC " + masterReplId + " 0");
          out.write(("$" + EMPTY_RDB.length + "\r\n").getBytes(StandardCharsets.UTF_8));
          out.write(EMPTY_RDB);
          out.flush();
          thisReplica = new ReplicaInfo(out);
          replicas.add(thisReplica);
          continue;
        }

        if (command.equals("WAIT") && cmdArgs.size() >= 3) {
          int numReplicas = Integer.parseInt(cmdArgs.get(1));
          long timeoutMs = Long.parseLong(cmdArgs.get(2));
          long targetOffset = masterReplOffset.get();

          if (replicas.isEmpty()) {
            out.write(":0\r\n".getBytes(StandardCharsets.UTF_8));
            out.flush();
            continue;
          }

          if (targetOffset == 0) {
            out.write((":" + replicas.size() + "\r\n").getBytes(StandardCharsets.UTF_8));
            out.flush();
            continue;
          }

          int ackedCount = countAckedReplicas(targetOffset);
          if (ackedCount < numReplicas) {
            byte[] getAckBytes = encodeStringArray(List.of("REPLCONF", "GETACK", "*"));
            for (ReplicaInfo r : replicas) {
              try {
                synchronized (r.out) {
                  r.out.write(getAckBytes);
                  r.out.flush();
                }
              } catch (IOException e) {
                replicas.remove(r);
              }
            }

            long deadline =
                (timeoutMs == 0) ? Long.MAX_VALUE : System.currentTimeMillis() + timeoutMs;
            synchronized (ackLock) {
              while (true) {
                ackedCount = countAckedReplicas(targetOffset);
                if (ackedCount >= numReplicas) {
                  break;
                }
                long remaining = deadline - System.currentTimeMillis();
                if (timeoutMs > 0 && remaining <= 0) {
                  break;
                }
                try {
                  if (timeoutMs == 0) {
                    ackLock.wait();
                  } else {
                    ackLock.wait(remaining);
                  }
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                  break;
                }
              }
            }
          }

          out.write((":" + ackedCount + "\r\n").getBytes(StandardCharsets.UTF_8));
          out.flush();
          continue;
        }

        if (command.equals("WATCH")) {
          if (inTransaction) {
            writeError(out, "ERR WATCH inside MULTI is not allowed");
          } else if (cmdArgs.size() < 2) {
            writeError(out, "ERR wrong number of arguments for 'watch' command");
          } else {
            for (int i = 1; i < cmdArgs.size(); i++) {
              String key = cmdArgs.get(i);
              watchedKeys.putIfAbsent(key, getKeyVersion(key));
            }
            writeSimpleString(out, "OK");
          }
          out.flush();
          continue;
        }

        if (command.equals("UNWATCH") && !inTransaction) {
          watchedKeys.clear();
          writeSimpleString(out, "OK");
          out.flush();
          continue;
        }

        if (command.equals("MULTI")) {
          if (inTransaction) {
            writeError(out, "ERR MULTI calls can not be nested");
          } else {
            inTransaction = true;
            txQueue.clear();
            writeSimpleString(out, "OK");
          }
          out.flush();
          continue;
        }

        if (command.equals("EXEC")) {
          if (!inTransaction) {
            writeError(out, "ERR EXEC without MULTI");
          } else {
            inTransaction = false;
            List<List<String>> commandsToRun = new ArrayList<>(txQueue);
            txQueue.clear();

            boolean dirty = false;
            for (Map.Entry<String, Long> watched : watchedKeys.entrySet()) {
              if (getKeyVersion(watched.getKey()) != watched.getValue()) {
                dirty = true;
                break;
              }
            }
            watchedKeys.clear();

            if (dirty) {
              out.write("*-1\r\n".getBytes(StandardCharsets.UTF_8));
            } else {
              out.write(("*" + commandsToRun.size() + "\r\n").getBytes(StandardCharsets.UTF_8));
              for (List<String> queuedCmd : commandsToRun) {
                ByteArrayOutputStream cmdOut = new ByteArrayOutputStream();
                executeCommand(queuedCmd, cmdOut, !isReplica, true);
                out.write(cmdOut.toByteArray());
              }
            }
          }
          out.flush();
          continue;
        }

        if (command.equals("DISCARD")) {
          if (!inTransaction) {
            writeError(out, "ERR DISCARD without MULTI");
          } else {
            inTransaction = false;
            txQueue.clear();
            watchedKeys.clear();
            writeSimpleString(out, "OK");
          }
          out.flush();
          continue;
        }

        if (inTransaction) {
          txQueue.add(cmdArgs);
          writeSimpleString(out, "QUEUED");
          out.flush();
          continue;
        }

        synchronized (out) {
          executeCommand(cmdArgs, out, !isReplica, true);
          out.flush();
        }
      }
    } catch (IOException e) {
      System.out.println("IOException: " + e.getMessage());
    } finally {
      if (thisReplica != null) {
        replicas.remove(thisReplica);
      }
      if (clientOutRef != null) {
        for (String ch : subscribedChannels) {
          Set<OutputStream> subs = pubsubChannels.get(ch);
          if (subs != null) {
            subs.remove(clientOutRef);
          }
        }
      }
    }
  }

  private static int countAckedReplicas(long targetOffset) {
    int count = 0;
    for (ReplicaInfo r : replicas) {
      if (r.ackOffset >= targetOffset) {
        count++;
      }
    }
    return count;
  }

  private static void propagateToReplicas(List<String> cmdArgs) {
    byte[] respBytes = encodeStringArray(cmdArgs);
    masterReplOffset.addAndGet(respBytes.length);
    for (ReplicaInfo r : replicas) {
      try {
        synchronized (r.out) {
          r.out.write(respBytes);
          r.out.flush();
        }
      } catch (IOException e) {
        replicas.remove(r);
      }
    }
  }

  private static byte[] getActiveBytes(String key) {
    Entry entry = store.get(key);
    if (entry == null) {
      return null;
    }
    if (entry.expiresAt != -1 && System.currentTimeMillis() > entry.expiresAt) {
      if (store.remove(key, entry)) {
        bumpKeyVersion(key);
      }
      return null;
    }
    return entry.rawBytes;
  }

  private static long encodeGeohash(double lon, double lat) {
    double normLat = (lat - GEO_MIN_LAT) / (GEO_MAX_LAT - GEO_MIN_LAT);
    double normLon = (lon - GEO_MIN_LON) / (GEO_MAX_LON - GEO_MIN_LON);
    long maxGrid = (1L << 26) - 1;
    long latInt = Math.min(Math.max((long) (normLat * (1L << 26)), 0L), maxGrid);
    long lonInt = Math.min(Math.max((long) (normLon * (1L << 26)), 0L), maxGrid);

    long hash = 0;
    for (int i = 25; i >= 0; i--) {
      hash = (hash << 1) | ((lonInt >> i) & 1L);
      hash = (hash << 1) | ((latInt >> i) & 1L);
    }
    return hash;
  }

  private static double[] decodeGeohash(double score) {
    long hash = (long) score;
    long lonInt = 0;
    long latInt = 0;
    for (int i = 25; i >= 0; i--) {
      lonInt = (lonInt << 1) | ((hash >> (2 * i + 1)) & 1L);
      latInt = (latInt << 1) | ((hash >> (2 * i)) & 1L);
    }
    double lon = GEO_MIN_LON + ((lonInt + 0.5) / (double) (1L << 26)) * (GEO_MAX_LON - GEO_MIN_LON);
    double lat = GEO_MIN_LAT + ((latInt + 0.5) / (double) (1L << 26)) * (GEO_MAX_LAT - GEO_MIN_LAT);
    return new double[] {lon, lat};
  }

  private static double geohashDistanceMeters(double lon1, double lat1, double lon2, double lat2) {
    double dLat = Math.toRadians(lat2 - lat1);
    double dLon = Math.toRadians(lon2 - lon1);
    double a =
        Math.sin(dLat / 2.0) * Math.sin(dLat / 2.0)
            + Math.cos(Math.toRadians(lat1))
                * Math.cos(Math.toRadians(lat2))
                * Math.sin(dLon / 2.0)
                * Math.sin(dLon / 2.0);
    double c = 2.0 * Math.asin(Math.sqrt(a));
    return GEO_EARTH_RADIUS_METERS * c;
  }

  private static double unitToMeters(double value, String unit) {
    String u = unit.toLowerCase();
    if (u.equals("km")) {
      return value * 1000.0;
    } else if (u.equals("mi")) {
      return value * 1609.34;
    } else if (u.equals("ft")) {
      return value * 0.3048;
    }
    return value;
  }

  private static double metersToUnit(double meters, String unit) {
    String u = unit.toLowerCase();
    if (u.equals("km")) {
      return meters / 1000.0;
    } else if (u.equals("mi")) {
      return meters / 1609.34;
    } else if (u.equals("ft")) {
      return meters / 0.3048;
    }
    return meters;
  }

  private static void executeCommand(
      List<String> cmdArgs, OutputStream out, boolean propagate, boolean logAof)
      throws IOException {
    String command = cmdArgs.get(0).toUpperCase();

    if (command.equals("PING")) {
      writeSimpleString(out, "PONG");

    } else if (command.equals("PUBLISH") && cmdArgs.size() >= 3) {
      String channel = cmdArgs.get(1);
      String message = cmdArgs.get(2);
      Set<OutputStream> subs = pubsubChannels.get(channel);
      int delivered = 0;
      if (subs != null) {
        byte[] msgBytes = encodeStringArray(List.of("message", channel, message));
        for (OutputStream subOut : subs) {
          try {
            synchronized (subOut) {
              subOut.write(msgBytes);
              subOut.flush();
            }
            delivered++;
          } catch (IOException e) {
            subs.remove(subOut);
          }
        }
      }
      out.write((":" + delivered + "\r\n").getBytes(StandardCharsets.UTF_8));

    } else if (command.equals("INFO")) {
      String role = isReplica ? "slave" : "master";
      String info =
          "role:"
              + role
              + "\r\n"
              + "master_replid:"
              + masterReplId
              + "\r\n"
              + "master_repl_offset:"
              + masterReplOffset.get();
      writeBulkString(out, info);

    } else if (command.equals("CONFIG")
        && cmdArgs.size() >= 3
        && cmdArgs.get(1).equalsIgnoreCase("GET")) {
      String param = cmdArgs.get(2).toLowerCase();
      if (param.equals("dir")) {
        writeStringArray(out, List.of("dir", rdbDir));
      } else if (param.equals("dbfilename")) {
        writeStringArray(out, List.of("dbfilename", rdbFilename));
      } else if (param.equals("appendonly")) {
        writeStringArray(out, List.of("appendonly", appendOnly));
      } else if (param.equals("appenddirname")) {
        writeStringArray(out, List.of("appenddirname", appendDirname));
      } else if (param.equals("appendfilename")) {
        writeStringArray(out, List.of("appendfilename", appendFilename));
      } else if (param.equals("appendfsync")) {
        writeStringArray(out, List.of("appendfsync", appendFsync));
      } else {
        writeStringArray(out, Collections.emptyList());
      }

    } else if (command.equals("KEYS") && cmdArgs.size() >= 2) {
      String pattern = cmdArgs.get(1);
      long now = System.currentTimeMillis();
      List<String> matchingKeys = new ArrayList<>();
      for (Map.Entry<String, Entry> e : store.entrySet()) {
        Entry entry = e.getValue();
        if (entry.expiresAt != -1 && now > entry.expiresAt) {
          store.remove(e.getKey(), entry);
          continue;
        }
        if (pattern.equals("*") || matchesGlob(pattern, e.getKey())) {
          matchingKeys.add(e.getKey());
        }
      }
      writeStringArray(out, matchingKeys);

    } else if (command.equals("UNWATCH")) {
      writeSimpleString(out, "OK");

    } else if (command.equals("ECHO") && cmdArgs.size() >= 2) {
      writeBulkString(out, cmdArgs.get(1));

    } else if (command.equals("SET") && cmdArgs.size() >= 3) {
      String key = cmdArgs.get(1);
      String value = cmdArgs.get(2);
      long expiresAt = -1;

      if (cmdArgs.size() >= 5) {
        String option = cmdArgs.get(3).toUpperCase();
        long duration = Long.parseLong(cmdArgs.get(4));
        if (option.equals("PX")) {
          expiresAt = System.currentTimeMillis() + duration;
        } else if (option.equals("EX")) {
          expiresAt = System.currentTimeMillis() + (duration * 1000);
        }
      }

      store.put(key, new Entry(value, expiresAt));
      bumpKeyVersion(key);
      if (propagate) {
        propagateToReplicas(cmdArgs);
      }
      if (logAof) {
        appendToAof(cmdArgs);
      }
      writeSimpleString(out, "OK");

    } else if (command.equals("GET") && cmdArgs.size() >= 2) {
      String key = cmdArgs.get(1);
      byte[] bytes = getActiveBytes(key);
      if (bytes != null) {
        writeBulkBytes(out, bytes);
      } else {
        out.write("$-1\r\n".getBytes(StandardCharsets.UTF_8));
      }

    } else if (command.equals("STRLEN") && cmdArgs.size() >= 2) {
      String key = cmdArgs.get(1);
      byte[] bytes = getActiveBytes(key);
      int len = (bytes == null) ? 0 : bytes.length;
      out.write((":" + len + "\r\n").getBytes(StandardCharsets.UTF_8));

    } else if (command.equals("SETBIT") && cmdArgs.size() >= 4) {
      String key = cmdArgs.get(1);
      long offset = Long.parseLong(cmdArgs.get(2));
      int bit = Integer.parseInt(cmdArgs.get(3));

      if (offset < 0) {
        writeError(out, "ERR bit offset is not an integer or out of range");
        return;
      }
      if (bit != 0 && bit != 1) {
        writeError(out, "ERR bit is not an integer or out of range");
        return;
      }

      int byteIndex = (int) (offset / 8);
      int bitPosition = 7 - (int) (offset % 8);
      final int[] oldBitHolder = new int[1];

      store.compute(
          key,
          (k, existing) -> {
            long now = System.currentTimeMillis();
            byte[] bytes;
            long exp = -1;
            if (existing == null || (existing.expiresAt != -1 && now > existing.expiresAt)) {
              bytes = new byte[byteIndex + 1];
            } else {
              exp = existing.expiresAt;
              if (existing.rawBytes.length <= byteIndex) {
                bytes = Arrays.copyOf(existing.rawBytes, byteIndex + 1);
              } else {
                bytes = Arrays.copyOf(existing.rawBytes, existing.rawBytes.length);
              }
            }

            oldBitHolder[0] = (bytes[byteIndex] >> bitPosition) & 1;
            if (bit == 1) {
              bytes[byteIndex] = (byte) (bytes[byteIndex] | (1 << bitPosition));
            } else {
              bytes[byteIndex] = (byte) (bytes[byteIndex] & ~(1 << bitPosition));
            }
            return new Entry(bytes, exp);
          });

      bumpKeyVersion(key);
      if (propagate) {
        propagateToReplicas(cmdArgs);
      }
      if (logAof) {
        appendToAof(cmdArgs);
      }
      out.write((":" + oldBitHolder[0] + "\r\n").getBytes(StandardCharsets.UTF_8));

    } else if (command.equals("GETBIT") && cmdArgs.size() >= 3) {
      String key = cmdArgs.get(1);
      long offset = Long.parseLong(cmdArgs.get(2));
      int bit = 0;

      if (offset >= 0) {
        byte[] bytes = getActiveBytes(key);
        if (bytes != null) {
          long byteIndex = offset / 8;
          if (byteIndex < bytes.length) {
            int bitPosition = 7 - (int) (offset % 8);
            bit = (bytes[(int) byteIndex] >> bitPosition) & 1;
          }
        }
      }
      out.write((":" + bit + "\r\n").getBytes(StandardCharsets.UTF_8));

    } else if (command.equals("BITCOUNT") && cmdArgs.size() >= 2) {
      String key = cmdArgs.get(1);
      byte[] bytes = getActiveBytes(key);
      long count = 0;

      if (bytes != null && bytes.length > 0) {
        if (cmdArgs.size() == 2) {
          for (byte b : bytes) {
            count += Integer.bitCount(b & 0xFF);
          }
        } else if (cmdArgs.size() >= 4) {
          long start = Long.parseLong(cmdArgs.get(2));
          long end = Long.parseLong(cmdArgs.get(3));
          boolean isBitMode = cmdArgs.size() >= 5 && cmdArgs.get(4).equalsIgnoreCase("BIT");

          if (!isBitMode) {
            int len = bytes.length;
            if (start < 0) start += len;
            if (end < 0) end += len;
            if (start < 0) start = 0;
            if (end >= len) end = len - 1;
            if (start <= end && start < len && end >= 0) {
              for (int i = (int) start; i <= (int) end; i++) {
                count += Integer.bitCount(bytes[i] & 0xFF);
              }
            }
          } else {
            long totalBits = (long) bytes.length * 8L;
            if (start < 0) start += totalBits;
            if (end < 0) end += totalBits;
            if (start < 0) start = 0;
            if (end >= totalBits) end = totalBits - 1;
            if (start <= end && start < totalBits && end >= 0) {
              for (long bitIdx = start; bitIdx <= end; bitIdx++) {
                int byteIdx = (int) (bitIdx / 8);
                int bitPos = 7 - (int) (bitIdx % 8);
                if (((bytes[byteIdx] >> bitPos) & 1) == 1) {
                  count++;
                }
              }
            }
          }
        }
      }
      out.write((":" + count + "\r\n").getBytes(StandardCharsets.UTF_8));

    } else if (command.equals("BITOP") && cmdArgs.size() >= 4) {
      String op = cmdArgs.get(1).toUpperCase();
      String destKey = cmdArgs.get(2);
      List<byte[]> sources = new ArrayList<>();
      int maxLen = 0;
      for (int i = 3; i < cmdArgs.size(); i++) {
        byte[] src = getActiveBytes(cmdArgs.get(i));
        if (src == null) {
          src = new byte[0];
        }
        sources.add(src);
        if (src.length > maxLen) {
          maxLen = src.length;
        }
      }

      if (maxLen == 0) {
        store.remove(destKey);
        bumpKeyVersion(destKey);
        if (propagate) {
          propagateToReplicas(cmdArgs);
        }
        if (logAof) {
          appendToAof(cmdArgs);
        }
        out.write(":0\r\n".getBytes(StandardCharsets.UTF_8));
        return;
      }

      byte[] result = new byte[maxLen];
      if (op.equals("AND")) {
        byte[] first = sources.get(0);
        for (int i = 0; i < maxLen; i++) {
          byte b = (i < first.length) ? first[i] : 0;
          for (int s = 1; s < sources.size(); s++) {
            byte[] src = sources.get(s);
            byte other = (i < src.length) ? src[i] : 0;
            b = (byte) (b & other);
          }
          result[i] = b;
        }
      } else if (op.equals("OR")) {
        for (byte[] src : sources) {
          for (int i = 0; i < src.length; i++) {
            result[i] = (byte) (result[i] | src[i]);
          }
        }
      } else if (op.equals("XOR")) {
        for (byte[] src : sources) {
          for (int i = 0; i < src.length; i++) {
            result[i] = (byte) (result[i] ^ src[i]);
          }
        }
      } else if (op.equals("NOT")) {
        byte[] first = sources.get(0);
        for (int i = 0; i < maxLen; i++) {
          result[i] = (byte) (~first[i]);
        }
      } else {
        writeError(out, "ERR syntax error");
        return;
      }

      store.put(destKey, new Entry(result, -1));
      bumpKeyVersion(destKey);
      if (propagate) {
        propagateToReplicas(cmdArgs);
      }
      if (logAof) {
        appendToAof(cmdArgs);
      }
      out.write((":" + maxLen + "\r\n").getBytes(StandardCharsets.UTF_8));

    } else if (command.equals("INCR") && cmdArgs.size() >= 2) {
      String key = cmdArgs.get(1);
      final String[] errorHolder = new String[1];
      final long[] newValHolder = new long[1];

      store.compute(
          key,
          (k, existing) -> {
            long now = System.currentTimeMillis();
            if (existing == null || (existing.expiresAt != -1 && now > existing.expiresAt)) {
              newValHolder[0] = 1L;
              return new Entry("1", -1);
            }
            try {
              long current = Long.parseLong(existing.asString());
              long next = Math.addExact(current, 1L);
              newValHolder[0] = next;
              return new Entry(String.valueOf(next), existing.expiresAt);
            } catch (NumberFormatException | ArithmeticException e) {
              errorHolder[0] = "ERR value is not an integer or out of range";
              return existing;
            }
          });

      if (errorHolder[0] != null) {
        writeError(out, errorHolder[0]);
      } else {
        bumpKeyVersion(key);
        if (propagate) {
          propagateToReplicas(cmdArgs);
        }
        if (logAof) {
          appendToAof(cmdArgs);
        }
        out.write((":" + newValHolder[0] + "\r\n").getBytes(StandardCharsets.UTF_8));
      }

    } else if (command.equals("TYPE") && cmdArgs.size() >= 2) {
      String key = cmdArgs.get(1);
      Entry entry = store.get(key);

      if (entry != null) {
        if (entry.expiresAt != -1 && System.currentTimeMillis() > entry.expiresAt) {
          if (store.remove(key, entry)) {
            bumpKeyVersion(key);
          }
          writeSimpleString(out, "none");
        } else {
          writeSimpleString(out, "string");
        }
      } else {
        boolean isList;
        synchronized (listLock) {
          List<String> list = listStore.get(key);
          isList = (list != null && !list.isEmpty());
        }
        if (isList) {
          writeSimpleString(out, "list");
        } else {
          boolean isStream;
          synchronized (streamLock) {
            StreamData s = streamStore.get(key);
            isStream = (s != null && !s.entries.isEmpty());
          }
          if (isStream) {
            writeSimpleString(out, "stream");
          } else {
            boolean isZSet;
            synchronized (zsetLock) {
              SortedSetData z = zsetStore.get(key);
              isZSet = (z != null && !z.entries.isEmpty());
            }
            writeSimpleString(out, isZSet ? "zset" : "none");
          }
        }
      }

    } else if (command.equals("GEOADD") && cmdArgs.size() >= 5 && (cmdArgs.size() - 2) % 3 == 0) {
      String key = cmdArgs.get(1);
      List<double[]> coords = new ArrayList<>();
      List<String> members = new ArrayList<>();

      for (int i = 2; i < cmdArgs.size(); i += 3) {
        double lon = Double.parseDouble(cmdArgs.get(i));
        double lat = Double.parseDouble(cmdArgs.get(i + 1));
        String member = cmdArgs.get(i + 2);
        if (lon < GEO_MIN_LON || lon > GEO_MAX_LON || lat < GEO_MIN_LAT || lat > GEO_MAX_LAT) {
          writeError(
              out,
              "ERR invalid longitude,latitude pair "
                  + cmdArgs.get(i)
                  + ","
                  + cmdArgs.get(i + 1));
          return;
        }
        coords.add(new double[] {lon, lat});
        members.add(member);
      }

      int addedCount = 0;
      synchronized (zsetLock) {
        SortedSetData zset = zsetStore.computeIfAbsent(key, k -> new SortedSetData());
        for (int i = 0; i < members.size(); i++) {
          double score = (double) encodeGeohash(coords.get(i)[0], coords.get(i)[1]);
          String member = members.get(i);
          Double oldScore = zset.scores.get(member);
          if (oldScore == null) {
            zset.scores.put(member, score);
            zset.entries.add(new ZSetEntry(member, score));
            addedCount++;
          } else if (Double.compare(oldScore, score) != 0) {
            zset.entries.remove(new ZSetEntry(member, oldScore));
            zset.scores.put(member, score);
            zset.entries.add(new ZSetEntry(member, score));
          }
        }
        bumpKeyVersion(key);
      }
      if (propagate) {
        propagateToReplicas(cmdArgs);
      }
      if (logAof) {
        appendToAof(cmdArgs);
      }
      out.write((":" + addedCount + "\r\n").getBytes(StandardCharsets.UTF_8));

    } else if (command.equals("GEOPOS") && cmdArgs.size() >= 2) {
      String key = cmdArgs.get(1);
      int count = cmdArgs.size() - 2;
      out.write(("*" + count + "\r\n").getBytes(StandardCharsets.UTF_8));

      synchronized (zsetLock) {
        SortedSetData zset = zsetStore.get(key);
        for (int i = 2; i < cmdArgs.size(); i++) {
          String member = cmdArgs.get(i);
          Double score = (zset == null) ? null : zset.scores.get(member);
          if (score == null) {
            out.write("*-1\r\n".getBytes(StandardCharsets.UTF_8));
          } else {
            double[] lonLat = decodeGeohash(score);
            writeStringArray(
                out, List.of(Double.toString(lonLat[0]), Double.toString(lonLat[1])));
          }
        }
      }

    } else if (command.equals("GEODIST") && cmdArgs.size() >= 4) {
      String key = cmdArgs.get(1);
      String m1 = cmdArgs.get(2);
      String m2 = cmdArgs.get(3);
      String unit = cmdArgs.size() >= 5 ? cmdArgs.get(4) : "m";

      Double s1;
      Double s2;
      synchronized (zsetLock) {
        SortedSetData zset = zsetStore.get(key);
        s1 = (zset == null) ? null : zset.scores.get(m1);
        s2 = (zset == null) ? null : zset.scores.get(m2);
      }

      if (s1 == null || s2 == null) {
        out.write("$-1\r\n".getBytes(StandardCharsets.UTF_8));
      } else {
        double[] c1 = decodeGeohash(s1);
        double[] c2 = decodeGeohash(s2);
        double distMeters = geohashDistanceMeters(c1[0], c1[1], c2[0], c2[1]);
        double distUnit = metersToUnit(distMeters, unit);
        writeBulkString(out, String.format(Locale.US, "%.4f", distUnit));
      }

    } else if (command.equals("GEOSEARCH") && cmdArgs.size() >= 6) {
      String key = cmdArgs.get(1);
      String fromMember = null;
      double centerLon = 0;
      double centerLat = 0;
      boolean hasCenter = false;
      boolean isRadius = false;
      double radiusMeters = 0;
      double boxWidthMeters = 0;
      double boxHeightMeters = 0;
      boolean sortAsc = false;
      boolean sortDesc = false;
      int limit = -1;

      for (int i = 2; i < cmdArgs.size(); i++) {
        String opt = cmdArgs.get(i).toUpperCase();
        if (opt.equals("FROMMEMBER") && i + 1 < cmdArgs.size()) {
          fromMember = cmdArgs.get(++i);
        } else if (opt.equals("FROMLONLAT") && i + 2 < cmdArgs.size()) {
          centerLon = Double.parseDouble(cmdArgs.get(++i));
          centerLat = Double.parseDouble(cmdArgs.get(++i));
          hasCenter = true;
        } else if (opt.equals("BYRADIUS") && i + 2 < cmdArgs.size()) {
          isRadius = true;
          double r = Double.parseDouble(cmdArgs.get(++i));
          String u = cmdArgs.get(++i);
          radiusMeters = unitToMeters(r, u);
        } else if (opt.equals("BYBOX") && i + 3 < cmdArgs.size()) {
          isRadius = false;
          double w = Double.parseDouble(cmdArgs.get(++i));
          double h = Double.parseDouble(cmdArgs.get(++i));
          String u = cmdArgs.get(++i);
          boxWidthMeters = unitToMeters(w, u);
          boxHeightMeters = unitToMeters(h, u);
        } else if (opt.equals("ASC")) {
          sortAsc = true;
        } else if (opt.equals("DESC")) {
          sortDesc = true;
        } else if (opt.equals("COUNT") && i + 1 < cmdArgs.size()) {
          limit = Integer.parseInt(cmdArgs.get(++i));
        }
      }

      List<String> matches = new ArrayList<>();
      synchronized (zsetLock) {
        SortedSetData zset = zsetStore.get(key);
        if (zset != null && !zset.entries.isEmpty()) {
          if (!hasCenter && fromMember != null) {
            Double memberScore = zset.scores.get(fromMember);
            if (memberScore != null) {
              double[] c = decodeGeohash(memberScore);
              centerLon = c[0];
              centerLat = c[1];
              hasCenter = true;
            }
          }

          if (hasCenter) {
            final double cLon = centerLon;
            final double cLat = centerLat;
            List<GeoMatch> found = new ArrayList<>();
            for (ZSetEntry e : zset.entries) {
              double[] pos = decodeGeohash(e.score);
              double dist = geohashDistanceMeters(cLon, cLat, pos[0], pos[1]);
              boolean inRange;
              if (isRadius) {
                inRange = dist <= radiusMeters;
              } else {
                double dx = geohashDistanceMeters(cLon, cLat, pos[0], cLat);
                double dy = geohashDistanceMeters(cLon, cLat, cLon, pos[1]);
                inRange = (dx <= boxWidthMeters / 2.0) && (dy <= boxHeightMeters / 2.0);
              }
              if (inRange) {
                found.add(new GeoMatch(e.member, dist));
              }
            }

            if (sortAsc) {
              found.sort((a, b) -> Double.compare(a.dist, b.dist));
            } else if (sortDesc) {
              found.sort((a, b) -> Double.compare(b.dist, a.dist));
            }

            int max = (limit > 0) ? Math.min(limit, found.size()) : found.size();
            for (int i = 0; i < max; i++) {
              matches.add(found.get(i).member);
            }
          }
        }
      }
      writeStringArray(out, matches);

    } else if (command.equals("ZADD") && cmdArgs.size() >= 4 && (cmdArgs.size() - 2) % 2 == 0) {
      String key = cmdArgs.get(1);
      int addedCount = 0;
      synchronized (zsetLock) {
        SortedSetData zset = zsetStore.computeIfAbsent(key, k -> new SortedSetData());
        for (int i = 2; i < cmdArgs.size(); i += 2) {
          double score = Double.parseDouble(cmdArgs.get(i));
          String member = cmdArgs.get(i + 1);
          Double oldScore = zset.scores.get(member);
          if (oldScore == null) {
            zset.scores.put(member, score);
            zset.entries.add(new ZSetEntry(member, score));
            addedCount++;
          } else if (Double.compare(oldScore, score) != 0) {
            zset.entries.remove(new ZSetEntry(member, oldScore));
            zset.scores.put(member, score);
            zset.entries.add(new ZSetEntry(member, score));
          }
        }
        bumpKeyVersion(key);
      }
      if (propagate) {
        propagateToReplicas(cmdArgs);
      }
      if (logAof) {
        appendToAof(cmdArgs);
      }
      out.write((":" + addedCount + "\r\n").getBytes(StandardCharsets.UTF_8));

    } else if (command.equals("ZRANK") && cmdArgs.size() >= 3) {
      String key = cmdArgs.get(1);
      String member = cmdArgs.get(2);
      int rank = -1;
      synchronized (zsetLock) {
        SortedSetData zset = zsetStore.get(key);
        if (zset != null && zset.scores.containsKey(member)) {
          int idx = 0;
          for (ZSetEntry e : zset.entries) {
            if (e.member.equals(member)) {
              rank = idx;
              break;
            }
            idx++;
          }
        }
      }
      if (rank == -1) {
        out.write("$-1\r\n".getBytes(StandardCharsets.UTF_8));
      } else {
        out.write((":" + rank + "\r\n").getBytes(StandardCharsets.UTF_8));
      }

    } else if (command.equals("ZRANGE") && cmdArgs.size() >= 4) {
      String key = cmdArgs.get(1);
      int start = Integer.parseInt(cmdArgs.get(2));
      int stop = Integer.parseInt(cmdArgs.get(3));

      List<String> result = new ArrayList<>();
      synchronized (zsetLock) {
        SortedSetData zset = zsetStore.get(key);
        if (zset != null && !zset.entries.isEmpty()) {
          int size = zset.entries.size();
          if (start < 0) start = size + start;
          if (stop < 0) stop = size + stop;
          if (start < 0) start = 0;

          if (start < size && start <= stop && stop >= 0) {
            int actualStop = Math.min(stop, size - 1);
            int idx = 0;
            for (ZSetEntry e : zset.entries) {
              if (idx >= start && idx <= actualStop) {
                result.add(e.member);
              } else if (idx > actualStop) {
                break;
              }
              idx++;
            }
          }
        }
      }
      writeStringArray(out, result);

    } else if (command.equals("ZCARD") && cmdArgs.size() >= 2) {
      String key = cmdArgs.get(1);
      int size;
      synchronized (zsetLock) {
        SortedSetData zset = zsetStore.get(key);
        size = (zset == null) ? 0 : zset.entries.size();
      }
      out.write((":" + size + "\r\n").getBytes(StandardCharsets.UTF_8));

    } else if (command.equals("ZSCORE") && cmdArgs.size() >= 3) {
      String key = cmdArgs.get(1);
      String member = cmdArgs.get(2);
      Double score;
      synchronized (zsetLock) {
        SortedSetData zset = zsetStore.get(key);
        score = (zset == null) ? null : zset.scores.get(member);
      }
      if (score == null) {
        out.write("$-1\r\n".getBytes(StandardCharsets.UTF_8));
      } else {
        writeBulkString(out, formatScore(score));
      }

    } else if (command.equals("ZREM") && cmdArgs.size() >= 3) {
      String key = cmdArgs.get(1);
      int removedCount = 0;
      synchronized (zsetLock) {
        SortedSetData zset = zsetStore.get(key);
        if (zset != null) {
          for (int i = 2; i < cmdArgs.size(); i++) {
            String member = cmdArgs.get(i);
            Double oldScore = zset.scores.remove(member);
            if (oldScore != null) {
              zset.entries.remove(new ZSetEntry(member, oldScore));
              removedCount++;
            }
          }
          if (removedCount > 0) {
            bumpKeyVersion(key);
            if (zset.entries.isEmpty()) {
              zsetStore.remove(key);
            }
          }
        }
      }
      if (removedCount > 0 && propagate) {
        propagateToReplicas(cmdArgs);
      }
      if (removedCount > 0 && logAof) {
        appendToAof(cmdArgs);
      }
      out.write((":" + removedCount + "\r\n").getBytes(StandardCharsets.UTF_8));

    } else if (command.equals("RPUSH") && cmdArgs.size() >= 3) {
      String key = cmdArgs.get(1);
      int newSize;
      synchronized (listLock) {
        List<String> list =
            listStore.computeIfAbsent(key, k -> Collections.synchronizedList(new ArrayList<>()));
        for (int i = 2; i < cmdArgs.size(); i++) {
          list.add(cmdArgs.get(i));
        }
        newSize = list.size();
        bumpKeyVersion(key);
        listLock.notifyAll();
      }
      if (propagate) {
        propagateToReplicas(cmdArgs);
      }
      if (logAof) {
        appendToAof(cmdArgs);
      }
      out.write((":" + newSize + "\r\n").getBytes(StandardCharsets.UTF_8));

    } else if (command.equals("LPUSH") && cmdArgs.size() >= 3) {
      String key = cmdArgs.get(1);
      int newSize;
      synchronized (listLock) {
        List<String> list =
            listStore.computeIfAbsent(key, k -> Collections.synchronizedList(new ArrayList<>()));
        for (int i = 2; i < cmdArgs.size(); i++) {
          list.add(0, cmdArgs.get(i));
        }
        newSize = list.size();
        bumpKeyVersion(key);
        listLock.notifyAll();
      }
      if (propagate) {
        propagateToReplicas(cmdArgs);
      }
      if (logAof) {
        appendToAof(cmdArgs);
      }
      out.write((":" + newSize + "\r\n").getBytes(StandardCharsets.UTF_8));

    } else if (command.equals("LRANGE") && cmdArgs.size() >= 4) {
      String key = cmdArgs.get(1);
      int start = Integer.parseInt(cmdArgs.get(2));
      int stop = Integer.parseInt(cmdArgs.get(3));

      synchronized (listLock) {
        List<String> list = listStore.get(key);
        if (list == null) {
          out.write("*0\r\n".getBytes(StandardCharsets.UTF_8));
        } else {
          int size = list.size();
          if (start < 0) start = size + start;
          if (stop < 0) stop = size + stop;
          if (start < 0) start = 0;

          if (start >= size || start > stop || stop < 0) {
            out.write("*0\r\n".getBytes(StandardCharsets.UTF_8));
          } else {
            int actualStop = Math.min(stop, size - 1);
            List<String> slice = list.subList(start, actualStop + 1);
            writeStringArray(out, slice);
          }
        }
      }

    } else if (command.equals("LLEN") && cmdArgs.size() >= 2) {
      String key = cmdArgs.get(1);
      synchronized (listLock) {
        List<String> list = listStore.get(key);
        int size = (list == null) ? 0 : list.size();
        out.write((":" + size + "\r\n").getBytes(StandardCharsets.UTF_8));
      }

    } else if (command.equals("LPOP") && cmdArgs.size() >= 2) {
      String key = cmdArgs.get(1);
      boolean hasCount = cmdArgs.size() >= 3;
      int count = hasCount ? Integer.parseInt(cmdArgs.get(2)) : 1;
      boolean modified = false;

      synchronized (listLock) {
        List<String> list = listStore.get(key);
        if (list == null || list.isEmpty()) {
          out.write((hasCount ? "*0\r\n" : "$-1\r\n").getBytes(StandardCharsets.UTF_8));
        } else if (!hasCount) {
          String removed = list.remove(0);
          bumpKeyVersion(key);
          modified = true;
          writeBulkString(out, removed);
        } else {
          int actualCount = Math.min(count, list.size());
          List<String> removedItems = new ArrayList<>(actualCount);
          for (int i = 0; i < actualCount; i++) {
            removedItems.add(list.remove(0));
          }
          if (actualCount > 0) {
            bumpKeyVersion(key);
            modified = true;
          }
          writeStringArray(out, removedItems);
        }
      }
      if (modified && propagate) {
        propagateToReplicas(cmdArgs);
      }
      if (modified && logAof) {
        appendToAof(cmdArgs);
      }

    } else if (command.equals("BLPOP") && cmdArgs.size() >= 3) {
      double timeoutSec = Double.parseDouble(cmdArgs.get(cmdArgs.size() - 1));
      long timeoutMs = (long) (timeoutSec * 1000);
      long deadline = (timeoutMs == 0) ? Long.MAX_VALUE : System.currentTimeMillis() + timeoutMs;

      List<String> keys = cmdArgs.subList(1, cmdArgs.size() - 1);
      String foundKey = null;
      String poppedValue = null;

      synchronized (listLock) {
        while (true) {
          for (String k : keys) {
            List<String> list = listStore.get(k);
            if (list != null && !list.isEmpty()) {
              foundKey = k;
              poppedValue = list.remove(0);
              bumpKeyVersion(k);
              break;
            }
          }

          if (foundKey != null) {
            break;
          }

          long remaining = deadline - System.currentTimeMillis();
          if (timeoutMs > 0 && remaining <= 0) {
            break;
          }

          try {
            if (timeoutMs == 0) {
              listLock.wait();
            } else {
              listLock.wait(remaining);
            }
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            break;
          }
        }
      }

      if (foundKey != null && poppedValue != null) {
        if (propagate) {
          propagateToReplicas(List.of("LPOP", foundKey));
        }
        if (logAof) {
          appendToAof(List.of("LPOP", foundKey));
        }
        writeStringArray(out, List.of(foundKey, poppedValue));
      } else {
        out.write("*-1\r\n".getBytes(StandardCharsets.UTF_8));
      }

    } else if (command.equals("XADD") && cmdArgs.size() >= 5 && (cmdArgs.size() - 3) % 2 == 0) {
      String key = cmdArgs.get(1);
      String rawId = cmdArgs.get(2);

      Map<String, String> fields = new LinkedHashMap<>();
      for (int i = 3; i < cmdArgs.size(); i += 2) {
        fields.put(cmdArgs.get(i), cmdArgs.get(i + 1));
      }

      String errorMsg = null;
      String createdId = null;

      synchronized (streamLock) {
        StreamData stream = streamStore.computeIfAbsent(key, k -> new StreamData());
        long ms;
        long seq;

        if (rawId.equals("*")) {
          ms = System.currentTimeMillis();
          if (stream.lastMs == ms) {
            seq = stream.lastSeq + 1;
          } else if (ms > stream.lastMs) {
            seq = 0;
          } else {
            ms = stream.lastMs;
            seq = stream.lastSeq + 1;
          }
        } else if (rawId.endsWith("-*")) {
          String msPart = rawId.substring(0, rawId.length() - 2);
          ms = Long.parseLong(msPart);
          if (stream.lastMs == ms) {
            seq = stream.lastSeq + 1;
          } else if (ms > stream.lastMs) {
            seq = (ms == 0) ? 1 : 0;
          } else {
            errorMsg =
                "ERR The ID specified in XADD is equal or smaller than the target stream top item";
            seq = -1;
          }
        } else {
          String[] parts = rawId.split("-", 2);
          if (parts.length != 2) {
            errorMsg = "ERR Invalid stream ID specified as stream command argument";
            ms = -1;
            seq = -1;
          } else {
            ms = Long.parseLong(parts[0]);
            seq = Long.parseLong(parts[1]);

            if (ms == 0 && seq == 0) {
              errorMsg = "ERR The ID specified in XADD must be greater than 0-0";
            } else if (stream.lastMs != -1
                && (ms < stream.lastMs || (ms == stream.lastMs && seq <= stream.lastSeq))) {
              errorMsg =
                  "ERR The ID specified in XADD is equal or smaller than the target stream top item";
            }
          }
        }

        if (errorMsg == null) {
          StreamEntry newEntry = new StreamEntry(ms, seq, fields);
          stream.entries.add(newEntry);
          stream.lastMs = ms;
          stream.lastSeq = seq;
          createdId = newEntry.id;
          bumpKeyVersion(key);
          streamLock.notifyAll();
        }
      }

      if (errorMsg != null) {
        writeError(out, errorMsg);
      } else {
        List<String> resolvedArgs = new ArrayList<>(cmdArgs);
        resolvedArgs.set(2, createdId);
        if (propagate) {
          propagateToReplicas(resolvedArgs);
        }
        if (logAof) {
          appendToAof(resolvedArgs);
        }
        writeBulkString(out, createdId);
      }

    } else if (command.equals("XRANGE") && cmdArgs.size() >= 4) {
      String key = cmdArgs.get(1);
      String startStr = cmdArgs.get(2);
      String endStr = cmdArgs.get(3);

      long startMs = startStr.equals("-") ? Long.MIN_VALUE : parseRangeIdMs(startStr, true);
      long startSeq = startStr.equals("-") ? 0L : parseRangeIdSeq(startStr, true);
      long endMs = endStr.equals("+") ? Long.MAX_VALUE : parseRangeIdMs(endStr, false);
      long endSeq = endStr.equals("+") ? Long.MAX_VALUE : parseRangeIdSeq(endStr, false);

      List<StreamEntry> matched = new ArrayList<>();
      synchronized (streamLock) {
        StreamData stream = streamStore.get(key);
        if (stream != null) {
          for (StreamEntry entry : stream.entries) {
            if (compareId(entry.ms, entry.seq, startMs, startSeq) >= 0
                && compareId(entry.ms, entry.seq, endMs, endSeq) <= 0) {
              matched.add(entry);
            }
          }
        }
      }

      writeStreamEntries(out, matched);

    } else if (command.equals("XREAD") && cmdArgs.size() >= 4) {
      int idx = 1;
      Long blockMs = null;

      if (cmdArgs.get(idx).equalsIgnoreCase("BLOCK")) {
        if (cmdArgs.size() < idx + 4) {
          writeError(out, "ERR syntax error");
          return;
        }
        blockMs = Long.parseLong(cmdArgs.get(idx + 1));
        idx += 2;
      }

      if (!cmdArgs.get(idx).equalsIgnoreCase("STREAMS")) {
        writeError(out, "ERR syntax error");
        return;
      }
      idx += 1;

      int remainingArgs = cmdArgs.size() - idx;
      if (remainingArgs < 2 || remainingArgs % 2 != 0) {
        writeError(
            out,
            "ERR Unbalanced XREAD list of streams: for each stream key an ID or '$' must be specified.");
        return;
      }

      int streamCount = remainingArgs / 2;
      List<String> keys = new ArrayList<>(streamCount);
      List<String> ids = new ArrayList<>(streamCount);
      for (int i = 0; i < streamCount; i++) {
        keys.add(cmdArgs.get(idx + i));
        ids.add(cmdArgs.get(idx + streamCount + i));
      }

      long deadline =
          (blockMs == null || blockMs == 0)
              ? Long.MAX_VALUE
              : System.currentTimeMillis() + blockMs;

      List<StreamResult> results;
      synchronized (streamLock) {
        List<long[]> resolvedBounds = new ArrayList<>(streamCount);
        for (int i = 0; i < streamCount; i++) {
          String idStr = ids.get(i);
          if (idStr.equals("$")) {
            StreamData s = streamStore.get(keys.get(i));
            if (s != null && s.lastMs != -1) {
              resolvedBounds.add(new long[] {s.lastMs, s.lastSeq});
            } else {
              resolvedBounds.add(new long[] {-1L, -1L});
            }
          } else {
            long ms = parseRangeIdMs(idStr, true);
            long seq = parseRangeIdSeq(idStr, true);
            resolvedBounds.add(new long[] {ms, seq});
          }
        }

        while (true) {
          results = collectXReadResults(keys, resolvedBounds);
          if (!results.isEmpty() || blockMs == null) {
            break;
          }

          long waitRemaining = deadline - System.currentTimeMillis();
          if (blockMs > 0 && waitRemaining <= 0) {
            break;
          }

          try {
            if (blockMs == 0) {
              streamLock.wait();
            } else {
              streamLock.wait(waitRemaining);
            }
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            break;
          }
        }
      }

      if (results.isEmpty()) {
        out.write("*-1\r\n".getBytes(StandardCharsets.UTF_8));
      } else {
        writeXReadResults(out, results);
      }
    } else {
      writeError(out, "ERR unknown command '" + command + "'");
    }
  }

  private static String formatScore(double score) {
    if (score == (long) score) {
      return Long.toString((long) score);
    }
    return Double.toString(score);
  }

  private static boolean matchesGlob(String pattern, String text) {
    StringBuilder regex = new StringBuilder("^");
    for (int i = 0; i < pattern.length(); i++) {
      char c = pattern.charAt(i);
      if (c == '*') {
        regex.append(".*");
      } else if (c == '?') {
        regex.append('.');
      } else if ("\\[]{}()+.^$|".indexOf(c) != -1) {
        regex.append('\\').append(c);
      } else {
        regex.append(c);
      }
    }
    regex.append('$');
    return text.matches(regex.toString());
  }

  private static class StreamResult {
    final String key;
    final List<StreamEntry> entries;

    StreamResult(String key, List<StreamEntry> entries) {
      this.key = key;
      this.entries = entries;
    }
  }

  private static List<StreamResult> collectXReadResults(List<String> keys, List<long[]> bounds) {
    List<StreamResult> results = new ArrayList<>();
    for (int i = 0; i < keys.size(); i++) {
      String key = keys.get(i);
      long minMs = bounds.get(i)[0];
      long minSeq = bounds.get(i)[1];

      StreamData stream = streamStore.get(key);
      if (stream == null || stream.entries.isEmpty()) {
        continue;
      }

      List<StreamEntry> matching = new ArrayList<>();
      for (StreamEntry entry : stream.entries) {
        if (compareId(entry.ms, entry.seq, minMs, minSeq) > 0) {
          matching.add(entry);
        }
      }

      if (!matching.isEmpty()) {
        results.add(new StreamResult(key, matching));
      }
    }
    return results;
  }

  private static long parseRangeIdMs(String id, boolean isStart) {
    if (!id.contains("-")) {
      return Long.parseLong(id);
    }
    String[] parts = id.split("-", 2);
    return Long.parseLong(parts[0]);
  }

  private static long parseRangeIdSeq(String id, boolean isStart) {
    if (!id.contains("-")) {
      return isStart ? 0L : Long.MAX_VALUE;
    }
    String[] parts = id.split("-", 2);
    return Long.parseLong(parts[1]);
  }

  private static int compareId(long ms1, long seq1, long ms2, long seq2) {
    if (ms1 != ms2) {
      return Long.compare(ms1, ms2);
    }
    return Long.compare(seq1, seq2);
  }

  private static List<String> readRespCommand(InputStream in) throws IOException {
    String line = readLine(in);
    if (line == null) {
      return null;
    }
    if (line.isEmpty()) {
      return Collections.emptyList();
    }

    if (line.startsWith("*")) {
      int count = Integer.parseInt(line.substring(1));
      if (count <= 0) {
        return Collections.emptyList();
      }
      List<String> args = new ArrayList<>(count);
      for (int i = 0; i < count; i++) {
        String bulkHeader = readLine(in);
        if (bulkHeader == null || !bulkHeader.startsWith("$")) {
          return null;
        }
        int len = Integer.parseInt(bulkHeader.substring(1));
        if (len < 0) {
          args.add(null);
          continue;
        }
        byte[] data = readExactBytes(in, len);
        if (data == null) {
          return null;
        }
        String crlf = readLine(in);
        if (crlf == null) {
          return null;
        }
        args.add(new String(data, StandardCharsets.UTF_8));
      }
      return args;
    }

    String[] tokens = line.trim().split("\\s+");
    List<String> args = new ArrayList<>();
    for (String t : tokens) {
      if (!t.isEmpty()) {
        args.add(t);
      }
    }
    return args;
  }

  private static String readLine(InputStream in) throws IOException {
    ByteArrayOutputStream buf = new ByteArrayOutputStream();
    int prev = -1;
    int curr;
    while ((curr = in.read()) != -1) {
      if (prev == '\r' && curr == '\n') {
        byte[] bytes = buf.toByteArray();
        return new String(bytes, 0, Math.max(0, bytes.length - 1), StandardCharsets.UTF_8);
      }
      buf.write(curr);
      prev = curr;
    }
    if (buf.size() == 0) {
      return null;
    }
    return buf.toString(StandardCharsets.UTF_8);
  }

  private static byte[] readExactBytes(InputStream in, int length) throws IOException {
    byte[] data = new byte[length];
    int total = 0;
    while (total < length) {
      int n = in.read(data, total, length - total);
      if (n == -1) {
        return null;
      }
      total += n;
    }
    return data;
  }

  private static byte[] encodeStringArray(List<String> items) {
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    try {
      writeStringArray(baos, items);
    } catch (IOException ignored) {
    }
    return baos.toByteArray();
  }

  private static void writeSimpleString(OutputStream out, String val) throws IOException {
    out.write(("+" + val + "\r\n").getBytes(StandardCharsets.UTF_8));
  }

  private static void writeError(OutputStream out, String msg) throws IOException {
    out.write(("-" + msg + "\r\n").getBytes(StandardCharsets.UTF_8));
  }

  private static void writeBulkBytes(OutputStream out, byte[] bytes) throws IOException {
    out.write(("$" + bytes.length + "\r\n").getBytes(StandardCharsets.UTF_8));
    out.write(bytes);
    out.write("\r\n".getBytes(StandardCharsets.UTF_8));
  }

  private static void writeBulkString(OutputStream out, String val) throws IOException {
    writeBulkBytes(out, val.getBytes(StandardCharsets.UTF_8));
  }

  private static void writeStringArray(OutputStream out, List<String> items) throws IOException {
    out.write(("*" + items.size() + "\r\n").getBytes(StandardCharsets.UTF_8));
    for (String item : items) {
      writeBulkString(out, item);
    }
  }

  private static void writeStreamEntries(OutputStream out, List<StreamEntry> entries)
      throws IOException {
    out.write(("*" + entries.size() + "\r\n").getBytes(StandardCharsets.UTF_8));
    for (StreamEntry entry : entries) {
      out.write("*2\r\n".getBytes(StandardCharsets.UTF_8));
      writeBulkString(out, entry.id);

      int fieldCount = entry.fields.size() * 2;
      out.write(("*" + fieldCount + "\r\n").getBytes(StandardCharsets.UTF_8));
      for (Map.Entry<String, String> kv : entry.fields.entrySet()) {
        writeBulkString(out, kv.getKey());
        writeBulkString(out, kv.getValue());
      }
    }
  }

  private static void writeXReadResults(OutputStream out, List<StreamResult> results)
      throws IOException {
    out.write(("*" + results.size() + "\r\n").getBytes(StandardCharsets.UTF_8));
    for (StreamResult res : results) {
      out.write("*2\r\n".getBytes(StandardCharsets.UTF_8));
      writeBulkString(out, res.key);
      writeStreamEntries(out, res.entries);
    }
  }
}