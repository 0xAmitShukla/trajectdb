// Exercise the exported Android/JVM JNI methods on a real JVM without an Android build.
package ai.futureagi.trajectdb;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Base64;
import java.util.regex.Pattern;
import static java.nio.charset.StandardCharsets.*;

public final class TrajectEdge {
    static native long nativeOpenPersistent(String path, String key, boolean sync, long checkpoint);
    static native int nativeSetEncryptionKey(long db, byte[] key);
    static native int nativeIsEncrypted(long db);
    static native String nativeExecJson(long db, String request);
    static native String nativeLastError();
    static native void nativeClose(long db);

    static String request(long db, String json) {
        String result = nativeExecJson(db, json);
        if (result == null) throw new AssertionError(nativeLastError());
        return result;
    }

    static String put(long db, String text) {
        String result = request(db, "{\"op\":\"put_blob\",\"text\":\"" + text + "\"}");
        var hash = Pattern.compile("\"hash\":\"([0-9a-f]{64})\"").matcher(result);
        if (!hash.find()) throw new AssertionError(result);
        return hash.group(1);
    }

    static void checkBlob(long db, String hash, String expected) {
        String result = request(db, "{\"op\":\"get_blob\",\"hash\":\"" + hash + "\"}");
        String b64 = Base64.getEncoder().encodeToString(expected.getBytes(UTF_8));
        if (!result.contains("\"data_b64\":\"" + b64 + "\"")) throw new AssertionError(result);
    }

    public static void main(String[] args) throws Exception {
        System.load(Path.of(args[0]).toAbsolutePath().toString());
        Path dir = Files.createTempDirectory("tdb-edge-jni");
        Path snapshot = dir.resolve("sensor.tedge");
        Path wal = dir.resolve("sensor.tedge.wal");
        String path = snapshot.toString();
        String a = "canary-A-before", b = "canary-B-after";
        byte[] key = new byte[32];
        Arrays.fill(key, (byte) 7);
        String ha, hb;
        long db = nativeOpenPersistent(path, null, false, 0);
        if (db <= 0) throw new AssertionError(nativeLastError());
        try {
            if (nativeIsEncrypted(db) != 0) throw new AssertionError("expected plaintext");
            ha = put(db, a);
            int rc = nativeSetEncryptionKey(db, key);
            System.out.printf("JNI set rc=%d encrypted=%d%n", rc, nativeIsEncrypted(db));
            if (rc != 0 || nativeIsEncrypted(db) != 1) throw new AssertionError(nativeLastError());
            hb = put(db, b);
        } finally {
            nativeClose(db);
        }
        db = nativeOpenPersistent(path, "07".repeat(32), false, 0);
        if (db <= 0) throw new AssertionError(nativeLastError());
        try {
            checkBlob(db, ha, a);
            checkBlob(db, hb, b);
        } finally {
            nativeClose(db);
        }
        if (nativeOpenPersistent(path, null, false, 0) != 0) throw new AssertionError("downgrade");
        for (Path file : new Path[]{snapshot, wal}) {
            String bytes = new String(Files.readAllBytes(file), ISO_8859_1);
            if (bytes.isEmpty() || bytes.contains(a) || bytes.contains(b)) throw new AssertionError(file);
        }
        try (var files = Files.list(dir)) {
            for (Path file : files.toList()) Files.delete(file);
        }
        Files.delete(dir);
        System.out.println("JNI encrypted reopen and both blob checks passed");
    }
}
