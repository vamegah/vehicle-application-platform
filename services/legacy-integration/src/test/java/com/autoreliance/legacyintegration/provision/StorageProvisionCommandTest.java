package com.autoreliance.legacyintegration.provision;
import static org.assertj.core.api.Assertions.assertThat;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.mock.env.MockEnvironment;
/**
 * Task 7.12b: the storage-provision command line. {@code --tenant} (the lowercase canonical UUID) and {@code --operator} (1 to 256
 * characters, no control character) are both required, once each, and nothing else is accepted (exit 2); a missing or malformed
 * {@code AUTORELIANCE_ENV} fails (exit 1) before any connection; a refusal exits 2 on stderr and a success 0 on stdout, one line each.
 */
class StorageProvisionCommandTest {
    static final String T = "5e1f0c2a-7b3d-4e8f-9a6b-1c2d3e4f5a6b";
    @Test
    void validArgumentsAreParsed() {
        StorageProvisionCommand.Arguments a = StorageProvisionCommand.parse(new String[] {"--operator", "fictional-operator", "--tenant", T});
        assertThat(a).isEqualTo(new StorageProvisionCommand.Arguments(UUID.fromString(T), "fictional-operator"));
    }
    @Test
    void invalidArgumentsAreRefused() {
        String[][] bad = {{}, {"--tenant", T}, {"--operator", "x"}, {"--tenant", T, "--operator"}, {"--tenant", T.toUpperCase(), "--operator", "x"},
                {"--tenant", "not-a-uuid", "--operator", "x"}, {"--tenant", T, "--tenant", T, "--operator", "x"},
                {"--tenant", T, "--operator", "x", "--operator", "y"}, {"--tenant", T, "--operator", " "}, {"--tenant", T, "--operator", "a\nb"},
                {"--tenant", T, "--operator", "x".repeat(257)}, {"--tenant", T, "--operator", "x", "--force"}, {"--tenant=" + T, "--operator", "x"}};
        for (String[] args : bad) {
            assertThat(StorageProvisionCommand.parse(args)).as(String.join(" ", args)).isNull();
            ByteArrayOutputStream err = new ByteArrayOutputStream();
            assertThat(StorageProvisionCommand.run(args, new MockEnvironment(), new PrintStream(new ByteArrayOutputStream()),
                    new PrintStream(err, true, StandardCharsets.UTF_8))).isEqualTo(StorageProvisionCommand.REFUSED);
            assertThat(err.toString(StandardCharsets.UTF_8)).startsWith("storage-provision: refused (INVALID_ARGUMENTS)");
        }
    }
    @Test
    void aMissingOrMalformedEnvironmentNameFailsBeforeAnyConnection() {
        for (MockEnvironment env : new MockEnvironment[] {new MockEnvironment(), new MockEnvironment().withProperty("AUTORELIANCE_ENV", "Dev-1")}) {
            ByteArrayOutputStream err = new ByteArrayOutputStream();
            assertThat(StorageProvisionCommand.run(new String[] {"--tenant", T, "--operator", "x"}, env, new PrintStream(new ByteArrayOutputStream()),
                    new PrintStream(err, true, StandardCharsets.UTF_8))).isEqualTo(StorageProvisionCommand.FAILED);
            assertThat(err.toString(StandardCharsets.UTF_8)).contains("AUTORELIANCE_ENV");
        }
    }
    @Test
    void aMissingDatabaseFailsWithExitOne() {
        ByteArrayOutputStream err = new ByteArrayOutputStream();
        assertThat(StorageProvisionCommand.run(new String[] {"--tenant", T, "--operator", "x"}, new MockEnvironment().withProperty("AUTORELIANCE_ENV",
                "ci"), new PrintStream(new ByteArrayOutputStream()), new PrintStream(err, true, StandardCharsets.UTF_8)))
                .isEqualTo(StorageProvisionCommand.FAILED);
        assertThat(err.toString(StandardCharsets.UTF_8)).startsWith("storage-provision: failed:");
    }
    @Test
    void theResultIsReportedOnOneLineWithItsExitCode() {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ByteArrayOutputStream err = new ByteArrayOutputStream();
        PrintStream o = new PrintStream(out, true, StandardCharsets.UTF_8);
        PrintStream e = new PrintStream(err, true, StandardCharsets.UTF_8);
        assertThat(StorageProvisionCommand.report(new StorageProvision.Result(StorageProvision.Outcome.PROVISIONED, null, "done"), o, e)).isZero();
        assertThat(StorageProvisionCommand.report(new StorageProvision.Result(StorageProvision.Outcome.UNCHANGED, null, "same"), o, e)).isZero();
        assertThat(StorageProvisionCommand.report(new StorageProvision.Result(StorageProvision.Outcome.REFUSED, "LAYOUT_CHANGE_REQUIRES_MIGRATION",
                "no"), o, e)).isEqualTo(2);
        assertThat(out.toString(StandardCharsets.UTF_8).lines()).containsExactly("storage-provision: provisioned: done", "storage-provision: unchanged: same");
        assertThat(err.toString(StandardCharsets.UTF_8).lines()).containsExactly("storage-provision: refused (LAYOUT_CHANGE_REQUIRES_MIGRATION): no");
    }
}
