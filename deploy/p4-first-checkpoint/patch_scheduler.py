"""Build the isolated Flink 2.2.1 scheduler with a startup-only deployment gate."""
import hashlib
from pathlib import Path
import sys
from zipfile import ZipFile


archive, output = map(Path, sys.argv[1:])
if hashlib.sha256(archive.read_bytes()).hexdigest() != (
    "b1a1d55f7ccdc9176ca58042ee100d6ccdcab7d35245e41d217f6817e6c9edb6"
):
    raise ValueError("Expected Flink 2.2.1 runtime source archive")
with ZipFile(archive) as upstream:
    source = upstream.read("org/apache/flink/runtime/checkpoint/CheckpointCoordinator.java").decode()


def replace(old, new):
    global source
    if source.count(old) != 1:
        raise ValueError("Unexpected Flink CheckpointCoordinator source")
    source = source.replace(old, new)


replace(
    "    private final JobID job;",
    """    private final JobID job;

    private final String deploymentGate = System.getenv("MARKETLENS_P4_CHECKPOINT_GATE_DIR");
    @GuardedBy("lock")
    private boolean deploymentReleased;
    @GuardedBy("lock")
    private boolean deploymentWaiting;

    // The private benchmark driver publishes a per-job ticket only after checking
    // current execution attempts, resolved source offsets and Kafka metadata.
    private boolean deploymentReady() {
        assert Thread.holdsLock(lock);
        if (deploymentGate == null || deploymentReleased) {
            return true;
        }
        if (!java.nio.file.Files.isRegularFile(java.nio.file.Path.of(deploymentGate, job.toHexString()))) {
            if (!deploymentWaiting) {
                LOG.info("ML_FIRST_CHECKPOINT waiting job={}", job);
                deploymentWaiting = true;
            }
            return false;
        }
        deploymentReleased = true;
        LOG.info("ML_FIRST_CHECKPOINT released job={} at={}", job, System.currentTimeMillis());
        return true;
    }""",
)
replace(
    """        CheckpointTriggerRequest request =
                new CheckpointTriggerRequest(props, externalSavepointLocation, isPeriodic);""",
    """        synchronized (lock) {
            if (!props.isSavepoint() && !deploymentReady()) {
                return FutureUtils.completedExceptionally(new IllegalStateException(
                        "Initial checkpoint is waiting for deployment readiness for " + job));
            }
        }
        CheckpointTriggerRequest request =
                new CheckpointTriggerRequest(props, externalSavepointLocation, isPeriodic);""",
)
replace(
    """                long checkpointInterval = getCurrentCheckpointInterval();
                if (checkpointInterval""",
    """                if (!deploymentReady()) {
                    scheduleTriggerWithDelay(clock.relativeTimeMillis(), 100L);
                    return;
                }
                long checkpointInterval = getCurrentCheckpointInterval();
                if (checkpointInterval""",
)
output.write_text(source, encoding="utf-8")
