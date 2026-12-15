package io.github.dsheirer.audio.broadcast.thinline;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class ThinlineRadioCoreLostSegmentTest
{
    @Test
    void segmentStillGettingAudioIsKept()
    {
        long now = 1_000_000;
        assertFalse(ThinlineRadioCoreBroadcaster.segmentLost(now - 2_000, now));
        assertFalse(ThinlineRadioCoreBroadcaster.segmentLost(now - ThinlineRadioCoreBroadcaster.LOST_SEGMENT_MS + 1, now));
    }

    @Test
    void segmentWithNoAudioForThirtySecondsIsCancelled()
    {
        // 78 FD DISP 15:57 Dec 15: a second segment on 770.0562 never completed and held the talkgroup two minutes.
        long now = 1_000_000;
        assertTrue(ThinlineRadioCoreBroadcaster.segmentLost(now - ThinlineRadioCoreBroadcaster.LOST_SEGMENT_MS, now));
        assertTrue(ThinlineRadioCoreBroadcaster.segmentLost(now - 115_000, now));
    }
}
