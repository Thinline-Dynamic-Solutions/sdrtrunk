/*
 * *****************************************************************************
 * Copyright (C) 2014-2026 Dennis Sheirer
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>
 * ****************************************************************************
 */
package io.github.dsheirer.module.decode.nbfm;

import com.fasterxml.jackson.dataformat.xml.XmlMapper;
import io.github.dsheirer.alias.AliasList;
import io.github.dsheirer.alias.AliasModel;
import io.github.dsheirer.audio.AudioModule;
import io.github.dsheirer.audio.AudioSegment;
import io.github.dsheirer.channel.state.SingleChannelState;
import io.github.dsheirer.controller.channel.Channel;
import io.github.dsheirer.module.decode.DecoderFactory;
import io.github.dsheirer.module.decode.squelch.SquelchDecoderConfig;
import io.github.dsheirer.module.decode.squelch.ctcss.CTCSSCode;
import io.github.dsheirer.sample.complex.ComplexSamples;
import io.github.dsheirer.source.SourceEvent;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests the NBFM call hold time through the channel state and audio module, which decide where a recording ends.
 */
class NBFMCallHoldTest
{
    private static final double SAMPLE_RATE = 25_000.0;
    private static final int BUFFER = 1_250; //50 milliseconds
    private static final double AUDIO_RATE = 8_000.0;
    /**
     * A dispatch split by two short breaks: seconds of signal, break, signal, break, signal, then quiet.
     */
    private static final double[] SPLIT_DISPATCH = {0.5, 4.9, 1.1, 7.5, 0.5, 5.7, 5.0};

    @Test
    void withoutHoldEachTransmissionIsARecording()
    {
        List<AudioSegment> segments = run(config(0), null, SPLIT_DISPATCH);
        assertEquals(3, segments.size());
        assertEquals(4.9, seconds(segments.get(0)), 0.2);
        assertEquals(7.5, seconds(segments.get(1)), 0.2);
        assertEquals(5.7, seconds(segments.get(2)), 0.2);
    }

    @Test
    void holdJoinsShortBreaksAndKeepsTheirTiming()
    {
        List<AudioSegment> segments = run(config(3_000), null, SPLIT_DISPATCH);
        assertEquals(1, segments.size());
        assertTrue(segments.getFirst().isComplete());
        //The breaks are in the recording, but the hold time isn't added to the end of it
        assertEquals(4.9 + 1.1 + 7.5 + 0.5 + 5.7, seconds(segments.getFirst()), 0.4);
    }

    @Test
    void breakLongerThanHoldStartsANewRecording()
    {
        List<AudioSegment> segments = run(config(3_000), null, 0.5, 2.0, 4.0, 2.0, 5.0);
        assertEquals(2, segments.size());
        assertEquals(2.0, seconds(segments.get(0)), 0.3);
        assertEquals(2.0, seconds(segments.get(1)), 0.3);
    }

    @Test
    void callStaysOpenUntilTheHoldTimeIsOver()
    {
        assertFalse(run(config(3_000), null, 0.5, 2.0, 2.5).getFirst().isComplete());
        assertTrue(run(config(3_000), null, 0.5, 2.0, 3.5).getFirst().isComplete());
    }

    /**
     * Audio playback abandons a call that has no new audio for one second.
     */
    @Test
    void heldCallKeepsGettingAudio()
    {
        DecodeConfigNBFM config = config(5_000);
        List<Integer> bufferAtAudio = new ArrayList<>();
        int[] current = new int[1];
        NBFMDecoder decoder = new NBFMDecoder(config);
        decoder.setBufferListener(audio -> bufferAtAudio.add(current[0]));
        decoder.start();
        decoder.getSourceEventListener().receive(SourceEvent.sampleRateChange(SAMPLE_RATE));

        for(ComplexSamples samples: signal(null, 0.5, 2.0, 4.5, 2.0))
        {
            decoder.receive(samples);
            current[0]++;
        }

        for(int x = 1; x < bufferAtAudio.size(); x++)
        {
            double gap = (bufferAtAudio.get(x) - bufferAtAudio.get(x - 1)) * BUFFER / SAMPLE_RATE;
            assertTrue(gap <= 0.7, "Gap without audio: " + gap);
        }
    }

    @Test
    void holdJoinsBreaksOnAToneSquelchChannel()
    {
        assertEquals(3, run(toneConfig(0), CTCSSCode.TONE_1000, SPLIT_DISPATCH).size());
        List<AudioSegment> held = run(toneConfig(3_000), CTCSSCode.TONE_1000, SPLIT_DISPATCH);
        assertEquals(1, held.size());
        assertTrue(held.getFirst().isComplete());
    }

    @Test
    void settingIsSavedCopiedAndChecked() throws Exception
    {
        DecodeConfigNBFM config = config(2_500);
        assertEquals(2_500, ((DecodeConfigNBFM)DecoderFactory.copy(config)).getCallHoldMilliseconds());

        XmlMapper mapper = new XmlMapper();
        String xml = mapper.writeValueAsString(config);
        assertEquals(2_500, mapper.readValue(xml, DecodeConfigNBFM.class).getCallHoldMilliseconds());

        //A playlist from before this setting has it off
        String old = xml.replaceAll(" callHoldMilliseconds=\"\\d+\"", "");
        assertFalse(old.contains("callHold"));
        assertEquals(0, mapper.readValue(old, DecodeConfigNBFM.class).getCallHoldMilliseconds());

        assertThrows(IllegalArgumentException.class, () -> config.setCallHoldMilliseconds(-1));
        assertThrows(IllegalArgumentException.class, () -> config.setCallHoldMilliseconds(10_001));
    }

    private static DecodeConfigNBFM config(int hold)
    {
        DecodeConfigNBFM config = new DecodeConfigNBFM();
        config.setCallHoldMilliseconds(hold);
        return config;
    }

    private static DecodeConfigNBFM toneConfig(int hold)
    {
        DecodeConfigNBFM config = config(hold);
        config.addSquelchDecoder(new SquelchDecoderConfig(SquelchDecoderConfig.SquelchType.CTCSS,
            CTCSSCode.TONE_1000.name()));
        return config;
    }

    /**
     * Runs a signal through the decoder, channel state and audio module.
     * @param durations in seconds, alternating quiet and signal, starting with quiet.
     * @return recordings
     */
    private static List<AudioSegment> run(DecodeConfigNBFM config, CTCSSCode tone, double... durations)
    {
        Channel channel = new Channel("Test");
        channel.setDecodeConfiguration(config);
        SingleChannelState state = new SingleChannelState(channel, new AliasModel());
        AudioModule audioModule = new AudioModule(new AliasList("Test"), List.of());
        List<AudioSegment> segments = new ArrayList<>();
        audioModule.setAudioSegmentListener(segments::add);
        state.setSquelchStateListener(audioModule.getSquelchStateListener());

        NBFMDecoder decoder = new NBFMDecoder(config);
        decoder.setMessageListener(message -> {});
        decoder.setDecoderStateListener(state.getDecoderStateListener());
        decoder.setBufferListener(audioModule);
        decoder.start();
        decoder.getSourceEventListener().receive(SourceEvent.sampleRateChange(SAMPLE_RATE));
        signal(tone, durations).forEach(decoder::receive);
        return segments;
    }

    private static double seconds(AudioSegment segment)
    {
        return segment.getAudioBuffers().stream().mapToInt(buffer -> buffer.length).sum() / AUDIO_RATE;
    }

    /**
     * FM signal with a 1 kHz tone (and optional CTCSS tone), over noise that is there all the time.
     */
    private static List<ComplexSamples> signal(CTCSSCode tone, double... durations)
    {
        int total = 0;

        for(double duration: durations)
        {
            total += (int)(duration * SAMPLE_RATE);
        }

        total = (total + BUFFER - 1) / BUFFER * BUFFER;
        float[] i = new float[total];
        float[] q = new float[total];
        Random random = new Random(35);
        int index = 0;
        double phase = 0.0;

        for(int segment = 0; segment < durations.length; segment++)
        {
            for(int x = 0; x < (int)(durations[segment] * SAMPLE_RATE); x++, index++)
            {
                if(segment % 2 == 1)
                {
                    double time = index / SAMPLE_RATE;
                    double frequency = 1_500.0 * Math.sin(2.0 * Math.PI * 1_000.0 * time);

                    if(tone != null)
                    {
                        frequency += 600.0 * Math.sin(2.0 * Math.PI * tone.getFrequency() * time);
                    }

                    phase += 2.0 * Math.PI * frequency / SAMPLE_RATE;
                    i[index] = (float)Math.cos(phase);
                    q[index] = (float)Math.sin(phase);
                }
            }
        }

        List<ComplexSamples> buffers = new ArrayList<>();

        for(int start = 0; start < total; start += BUFFER)
        {
            float[] bufferI = new float[BUFFER];
            float[] bufferQ = new float[BUFFER];

            for(int x = 0; x < BUFFER; x++)
            {
                bufferI[x] = i[start + x] + (float)random.nextGaussian() * 0.01f;
                bufferQ[x] = q[start + x] + (float)random.nextGaussian() * 0.01f;
            }

            buffers.add(new ComplexSamples(bufferI, bufferQ, 0));
        }

        return buffers;
    }
}
