package xenny;

import java.util.ServiceLoader;
import xenny.cleaner.CleanRunner;
import xenny.ingest.IngestRunner;

/** Runs one stage of the pipeline on the classpath: "ingest" or "clean". */
public final class Main {

    public static void main(String[] args) throws Exception {
        Pipeline<?, ?> pipeline = ServiceLoader.load(Pipeline.class).findFirst()
            .orElseThrow(() -> new IllegalStateException("No xenny.Pipeline on the classpath"));
        switch (args.length == 1 ? args[0] : "") {
            case "ingest" -> IngestRunner.run(pipeline);
            case "clean" -> CleanRunner.run(pipeline);
            default -> throw new IllegalArgumentException("Usage: ingest | clean");
        }
    }
}
