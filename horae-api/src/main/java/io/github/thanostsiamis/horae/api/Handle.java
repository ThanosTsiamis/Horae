package io.github.thanostsiamis.horae.api;

/** Control handle for one registered schedule. */
public interface Handle {

    ScheduleId id();

    void pause();

    void resume();

    void cancel();

    /** Fire this schedule now, without disturbing its regular fire times. */
    void triggerNow();

    ScheduleSnapshot info();
}
