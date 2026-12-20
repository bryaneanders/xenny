package xenny;

import java.util.ServiceLoader;
import xenny.cleaner.CleanRunner;
import xenny.ingest.IngestRunner;
import xenny.sink.SinkRunner;

/**
 * Runs one stage of the pipeline on the classpath: "ingest" or "clean". With --once the stage
 * works through what is waiting and exits, for batch jobs; without it, it runs until stopped.
 * "ingest --once PATH" ingests just that file or folder of the bucket. "finish" ends a batch: it
 * runs the sinks until the lake has every row, then moves the ingested files to processed/.
 */
public final class Main {

    public static void main(String[] args) throws Exception {
        Pipeline<?, ?> pipeline = ServiceLoader.load(Pipeline.class).findFirst()
            .orElseThrow(() -> new IllegalStateException("No xenny.Pipeline on the classpath"));
        boolean once = args.length >= 2 && args[1].equals("--once");
        String path = once && args.length == 3 ? args[2] : null;
        boolean valid = args.length == 1 || (once && args.length == 2) || (path != null && args[0].equals("ingest"));
        switch (valid ? args[0] : "") {
            case "ingest" -> IngestRunner.run(pipeline, once, path);
            case "clean" -> CleanRunner.run(pipeline, once);
            case "finish" -> {
                SinkRunner.run();
                // Only now that the lake has the rows, so a batch that fails earlier can simply run again.
                IngestRunner.fileIngested(pipeline);
            }
            default -> throw new IllegalArgumentException("Usage: ingest [--once [PATH]] | clean [--once] | finish");
        }
        // Client threads would otherwise keep the JVM alive after a --once run.
        System.exit(0);
    }
}
