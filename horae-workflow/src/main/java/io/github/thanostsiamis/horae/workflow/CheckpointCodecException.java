package io.github.thanostsiamis.horae.workflow;

import io.github.thanostsiamis.horae.api.HoraeException;

/** A stored checkpoint could not be encoded or decoded. */
public final class CheckpointCodecException extends HoraeException {
    public CheckpointCodecException(String message, Throwable cause) {
        super("CHECKPOINT_CODEC", message, cause);
    }
}
