package io.github.thanostsiamis.horae.workflow;

import io.github.thanostsiamis.horae.api.HoraeException;

/** A replay tried to write a different result into an already committed checkpoint. */
public final class CheckpointConflictException extends HoraeException {
    public CheckpointConflictException(String message) {
        super("CHECKPOINT_CONFLICT", message);
    }
}
