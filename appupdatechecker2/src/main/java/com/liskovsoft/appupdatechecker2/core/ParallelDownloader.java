package com.liskovsoft.appupdatechecker2.core;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.RandomAccessFile;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicLong;

/**
 * HR TUBE(update-speed): downloads one file over several HTTP connections at once, each asking for
 * its own byte range, so a link that limits every single connection (common for big release files
 * on a mobile network) gives the sum of them. A part that dies is retried from where it stopped.
 *
 * <p>Plain java.net only, no Android classes. {@link #run()} answers false whenever the server does
 * not support ranges, a part keeps failing or the download was cancelled; the caller then falls back
 * to the old single-connection download. The output file is deleted on any failure.</p>
 */
final class ParallelDownloader {
    interface Progress {
        void update(long bytesRead, long total, boolean done);
    }

    private static final int PARTS = 4;
    /** Below this the extra connections cost more than they save. */
    private static final long MIN_SIZE_BYTES = 2L * 1024 * 1024;
    private static final int CONNECT_TIMEOUT_MS = 10_000;
    private static final int READ_TIMEOUT_MS = 12_000;
    private static final int RETRIES_PER_PART = 4;

    private final String mUrl;
    private final File mFile;
    private final Progress mProgress;
    private final int mParts;
    private final Set<HttpURLConnection> mOpen = Collections.newSetFromMap(new ConcurrentHashMap<HttpURLConnection, Boolean>());
    private final AtomicLong mDone = new AtomicLong();
    private volatile boolean mStop;

    ParallelDownloader(String url, File file, Progress progress) {
        this(url, file, progress, PARTS);
    }

    ParallelDownloader(String url, File file, Progress progress, int parts) {
        mUrl = url;
        mFile = file;
        mProgress = progress;
        mParts = Math.max(1, parts);
    }

    /** Aborts every transfer at once; {@link #run()} then returns false. */
    void cancel() {
        mStop = true;
        for (HttpURLConnection connection : mOpen) {
            connection.disconnect();
        }
    }

    /** @return true when {@code file} holds the complete download */
    boolean run() {
        boolean ok = false;

        try {
            ok = download();
        } catch (Exception ex) {
            ok = false;
        } finally {
            if (!ok) {
                //noinspection ResultOfMethodCallIgnored
                mFile.delete();
            }
        }

        return ok;
    }

    private boolean download() throws IOException {
        long total = -1;
        String source = null;
        HttpURLConnection probe = null;

        try {
            // One byte: tells the file size (Content-Range) and, through the redirect GitHub does to its
            // file servers, the address the parts must use. 206 means the server really does ranges.
            probe = open(mUrl, 0, 0);
            if (probe.getResponseCode() != 206) {
                return false;
            }
            total = parseTotal(probe.getHeaderField("Content-Range"));
            source = probe.getURL().toString();
        } finally {
            close(probe);
        }

        if (total < MIN_SIZE_BYTES || source == null || mStop) {
            return false;
        }

        final long size = total;
        final String address = source;
        long partSize = (size + mParts - 1) / mParts;
        ExecutorService pool = Executors.newFixedThreadPool(mParts);

        try (RandomAccessFile out = new RandomAccessFile(mFile, "rw")) {
            out.setLength(size);
            final FileChannel channel = out.getChannel();
            List<Future<Boolean>> parts = new ArrayList<>();

            for (int index = 0; index < mParts; index++) {
                final long from = index * partSize;
                final long to = Math.min(size - 1, from + partSize - 1);
                if (from > to) {
                    break;
                }
                parts.add(pool.submit(() -> fetchPart(address, channel, from, to, size)));
            }

            boolean allOk = true;
            for (Future<Boolean> part : parts) {
                boolean partOk;
                try {
                    partOk = part.get();
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    partOk = false;
                } catch (Exception ex) {
                    partOk = false;
                }
                if (!partOk) {
                    allOk = false;
                    mStop = true; // the other parts need not go on
                    cancel();
                }
            }

            if (!allOk || mStop) {
                return false;
            }
        } finally {
            pool.shutdownNow();
        }

        if (mFile.length() != size) {
            return false;
        }

        mProgress.update(size, size, true);
        return true;
    }

    private boolean fetchPart(String address, FileChannel channel, long from, long to, long size) {
        long position = from;
        int attempt = 0;
        byte[] buffer = new byte[64 * 1024];

        while (position <= to && !mStop) {
            HttpURLConnection connection = null;
            try {
                connection = open(address, position, to);
                int code = connection.getResponseCode();
                if (code != 206) {
                    throw new IOException("HTTP " + code);
                }

                try (InputStream in = connection.getInputStream()) {
                    while (position <= to && !mStop) {
                        int want = (int) Math.min(buffer.length, to - position + 1);
                        int got = in.read(buffer, 0, want);
                        if (got <= 0) {
                            break;
                        }

                        ByteBuffer chunk = ByteBuffer.wrap(buffer, 0, got);
                        long at = position;
                        while (chunk.hasRemaining()) {
                            at += channel.write(chunk, at);
                        }
                        position = at;
                        attempt = 0;
                        report(got, size);
                    }
                }
            } catch (IOException ex) {
                if (mStop) {
                    return false;
                }
                attempt++;
                if (attempt > RETRIES_PER_PART) {
                    return false;
                }
                if (!pause(400L * attempt)) {
                    return false;
                }
                continue;
            } finally {
                close(connection);
            }

            if (position <= to && !mStop) {
                // The stream ended early without an error: ask again from here, a few times at most
                attempt++;
                if (attempt > RETRIES_PER_PART) {
                    return false;
                }
            }
        }

        return position > to && !mStop;
    }

    private void report(int bytes, long size) {
        long soFar = mDone.addAndGet(bytes);
        synchronized (mProgress) {
            mProgress.update(soFar, size, false);
        }
    }

    private HttpURLConnection open(String address, long from, long to) throws IOException {
        HttpURLConnection connection = (HttpURLConnection) new URL(address).openConnection();
        connection.setConnectTimeout(CONNECT_TIMEOUT_MS);
        connection.setReadTimeout(READ_TIMEOUT_MS);
        connection.setInstanceFollowRedirects(true);
        connection.setRequestProperty("Range", "bytes=" + from + "-" + to);
        connection.setRequestProperty("Accept-Encoding", "identity");
        connection.setRequestProperty("User-Agent", "HR TUBE");
        mOpen.add(connection);
        return connection;
    }

    private void close(HttpURLConnection connection) {
        if (connection != null) {
            mOpen.remove(connection);
            connection.disconnect();
        }
    }

    private static boolean pause(long ms) {
        try {
            Thread.sleep(ms);
            return true;
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    /** "bytes 0-0/40894976" -> 40894976; -1 when the size is unknown ("*") or the header is odd. */
    static long parseTotal(String contentRange) {
        if (contentRange == null) {
            return -1;
        }

        int slash = contentRange.lastIndexOf('/');
        if (slash < 0) {
            return -1;
        }

        try {
            return Long.parseLong(contentRange.substring(slash + 1).trim());
        } catch (NumberFormatException ex) {
            return -1;
        }
    }
}
