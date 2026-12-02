import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class Main {
  private static class Entry {
    final String value;
    final long expiresAt; // -1 means no expiry

    Entry(String value, long expiresAt) {
      this.value = value;
      this.expiresAt = expiresAt;
    }
  }

  private static final Map<String, Entry> store = new ConcurrentHashMap<>();
  private static final Map<String, List<String>> listStore = new ConcurrentHashMap<>();
  private static final Object listLock = new Object();

  public static void main(String[] args) {
    int port = 6379;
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

  private static void handleClient(Socket clientSocket) {
    try (clientSocket;
        InputStream inputStream = clientSocket.getInputStream();
        OutputStream outputStream = clientSocket.getOutputStream()) {

      int bufferSize = 1024;
      byte[] buffer = new byte[bufferSize];
      int bytesRead;

      while ((bytesRead = inputStream.read(buffer)) != -1) {
        String request = new String(buffer, 0, bytesRead);
        String[] parts = request.split("\r\n");

        if (parts.length >= 3) {
          int cmdIdx = 2;
          int keyIdx = 4;
          int valIdx = 6;

          String command = parts[cmdIdx].toUpperCase();

          if (command.equals("PING")) {
            outputStream.write("+PONG\r\n".getBytes());

          } else if (command.equals("ECHO") && parts.length >= 5) {
            String arg = parts[keyIdx];
            String response = "$" + arg.length() + "\r\n" + arg + "\r\n";
            outputStream.write(response.getBytes());

          } else if (command.equals("SET") && parts.length >= 7) {
            String key = parts[keyIdx];
            String value = parts[valIdx];
            long expiresAt = -1;

            if (parts.length >= 11) {
              int optIdx = 8;
              int durIdx = 10;
              String option = parts[optIdx].toUpperCase();
              long duration = Long.parseLong(parts[durIdx]);
              if (option.equals("PX")) {
                expiresAt = System.currentTimeMillis() + duration;
              } else if (option.equals("EX")) {
                expiresAt = System.currentTimeMillis() + (duration * 1000);
              }
            }

            store.put(key, new Entry(value, expiresAt));
            outputStream.write("+OK\r\n".getBytes());

          } else if (command.equals("GET") && parts.length >= 5) {
            String key = parts[keyIdx];
            Entry entry = store.get(key);

            if (entry != null) {
              if (entry.expiresAt != -1 && System.currentTimeMillis() > entry.expiresAt) {
                store.remove(key);
                outputStream.write("$-1\r\n".getBytes());
              } else {
                String response = "$" + entry.value.length() + "\r\n" + entry.value + "\r\n";
                outputStream.write(response.getBytes());
              }
            } else {
              outputStream.write("$-1\r\n".getBytes());
            }

          } else if (command.equals("TYPE") && parts.length >= 5) {
            String key = parts[keyIdx];
            Entry entry = store.get(key);

            if (entry != null) {
              if (entry.expiresAt != -1 && System.currentTimeMillis() > entry.expiresAt) {
                store.remove(key);
                outputStream.write("+none\r\n".getBytes());
              } else {
                outputStream.write("+string\r\n".getBytes());
              }
            } else {
              synchronized (listLock) {
                List<String> list = listStore.get(key);
                if (list != null && !list.isEmpty()) {
                  outputStream.write("+list\r\n".getBytes());
                } else {
                  outputStream.write("+none\r\n".getBytes());
                }
              }
            }

          } else if (command.equals("RPUSH") && parts.length >= 7) {
            String key = parts[keyIdx];
            int newSize;
            synchronized (listLock) {
              List<String> list = listStore.computeIfAbsent(
                  key, k -> Collections.synchronizedList(new ArrayList<>()));
              for (int i = 6; i < parts.length; i += 2) {
                list.add(parts[i]);
              }
              newSize = list.size();
              listLock.notifyAll();
            }
            outputStream.write((":" + newSize + "\r\n").getBytes());

          } else if (command.equals("LPUSH") && parts.length >= 7) {
            String key = parts[keyIdx];
            int newSize;
            synchronized (listLock) {
              List<String> list = listStore.computeIfAbsent(
                  key, k -> Collections.synchronizedList(new ArrayList<>()));
              for (int i = 6; i < parts.length; i += 2) {
                list.add(0, parts[i]);
              }
              newSize = list.size();
              listLock.notifyAll();
            }
            outputStream.write((":" + newSize + "\r\n").getBytes());

          } else if (command.equals("LRANGE") && parts.length >= 9) {
            String key = parts[keyIdx];
            int startIdx = 6;
            int stopIdx = 8;
            int start = Integer.parseInt(parts[startIdx]);
            int stop = Integer.parseInt(parts[stopIdx]);

            synchronized (listLock) {
              List<String> list = listStore.get(key);
              if (list == null) {
                outputStream.write("*0\r\n".getBytes());
              } else {
                int size = list.size();
                if (start < 0) start = size + start;
                if (stop < 0) stop = size + stop;
                if (start < 0) start = 0;

                if (start >= size || start > stop || stop < 0) {
                  outputStream.write("*0\r\n".getBytes());
                } else {
                  int actualStop = Math.min(stop, size - 1);
                  int count = actualStop - start + 1;
                  StringBuilder sb = new StringBuilder();
                  sb.append("*").append(count).append("\r\n");
                  for (int i = start; i <= actualStop; i++) {
                    String item = list.get(i);
                    sb.append("$").append(item.length()).append("\r\n").append(item).append("\r\n");
                  }
                  outputStream.write(sb.toString().getBytes());
                }
              }
            }

          } else if (command.equals("LLEN") && parts.length >= 5) {
            String key = parts[keyIdx];
            synchronized (listLock) {
              List<String> list = listStore.get(key);
              int size = (list == null) ? 0 : list.size();
              outputStream.write((":" + size + "\r\n").getBytes());
            }

          } else if (command.equals("LPOP") && parts.length >= 5) {
            String key = parts[keyIdx];
            boolean hasCount = parts.length >= 7;
            int count = hasCount ? Integer.parseInt(parts[valIdx]) : 1;

            synchronized (listLock) {
              List<String> list = listStore.get(key);
              if (list == null || list.isEmpty()) {
                outputStream.write((hasCount ? "*0\r\n" : "$-1\r\n").getBytes());
              } else if (!hasCount) {
                String removed = list.remove(0);
                String response = "$" + removed.length() + "\r\n" + removed + "\r\n";
                outputStream.write(response.getBytes());
              } else {
                int actualCount = Math.min(count, list.size());
                StringBuilder sb = new StringBuilder();
                sb.append("*").append(actualCount).append("\r\n");
                for (int i = 0; i < actualCount; i++) {
                  String removed = list.remove(0);
                  sb.append("$").append(removed.length()).append("\r\n").append(removed).append("\r\n");
                }
                outputStream.write(sb.toString().getBytes());
              }
            }

          } else if (command.equals("BLPOP") && parts.length >= 7) {
            // Last argument in parts is the timeout (in seconds, supports decimals like 0.5)
            int timeoutIdx = parts.length - 1;
            double timeoutSec = Double.parseDouble(parts[timeoutIdx]);
            long timeoutMs = (long) (timeoutSec * 1000);
            long deadline = (timeoutMs == 0) ? Long.MAX_VALUE : System.currentTimeMillis() + timeoutMs;

            // Keys are between index 4 and timeoutIdx - 2
            List<String> keys = new ArrayList<>();
            for (int i = 4; i < timeoutIdx; i += 2) {
              keys.add(parts[i]);
            }

            String foundKey = null;
            String poppedValue = null;

            synchronized (listLock) {
              while (true) {
                for (String k : keys) {
                  List<String> list = listStore.get(k);
                  if (list != null && !list.isEmpty()) {
                    foundKey = k;
                    poppedValue = list.remove(0);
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
              String response =
                  "*2\r\n$"
                      + foundKey.length()
                      + "\r\n"
                      + foundKey
                      + "\r\n$"
                      + poppedValue.length()
                      + "\r\n"
                      + poppedValue
                      + "\r\n";
              outputStream.write(response.getBytes());
            } else {
              // Null array on timeout (RESP2)
              outputStream.write("*-1\r\n".getBytes());
            }
          }
          outputStream.flush();
        }
      }
    } catch (IOException e) {
      System.out.println("IOException: " + e.getMessage());
    }
  }
}