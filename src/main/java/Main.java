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

      byte[] buffer = new byte[1024];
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
          } else if (command.equals("RPUSH") && parts.length >= 7) {
            String key = parts[keyIdx];
            List<String> list = listStore.computeIfAbsent(
                key, k -> Collections.synchronizedList(new ArrayList<>()));

            int newSize;
            synchronized (list) {
              for (int i = 6; i < parts.length; i += 2) {
                list.add(parts[i]);
              }
              newSize = list.size();
            }

            String response = ":" + newSize + "\r\n";
            outputStream.write(response.getBytes());
          } else if (command.equals("LRANGE") && parts.length >= 9) {
            String key = parts[keyIdx];
            int startIdx = 6;
            int stopIdx = 8;
            int start = Integer.parseInt(parts[startIdx]);
            int stop = Integer.parseInt(parts[stopIdx]);

            List<String> list = listStore.get(key);
            if (list == null) {
              outputStream.write("*0\r\n".getBytes());
            } else {
              StringBuilder sb = new StringBuilder();
              synchronized (list) {
                int size = list.size();
                if (start >= size || start > stop) {
                  sb.append("*0\r\n");
                } else {
                  int actualStop = Math.min(stop, size - 1);
                  int count = actualStop - start + 1;
                  sb.append("*").append(count).append("\r\n");
                  for (int i = start; i <= actualStop; i++) {
                    String item = list.get(i);
                    sb.append("$").append(item.length()).append("\r\n").append(item).append("\r\n");
                  }
                }
              }
              outputStream.write(sb.toString().getBytes());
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