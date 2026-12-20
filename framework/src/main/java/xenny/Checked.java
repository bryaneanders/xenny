package xenny;

/** A raw record after checking: either its clean form, or the name of the rule it failed. */
public record Checked<R, C>(R raw, C clean, String failedRule) {

    public static <R, C> Checked<R, C> pass(R raw, C clean) {
        return new Checked<>(raw, clean, null);
    }

    public static <R, C> Checked<R, C> reject(R raw, String rule) {
        return new Checked<>(raw, null, rule);
    }
}
