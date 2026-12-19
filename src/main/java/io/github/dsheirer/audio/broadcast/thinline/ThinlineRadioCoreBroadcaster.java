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

package io.github.dsheirer.audio.broadcast.thinline;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.dsheirer.alias.Alias;
import io.github.dsheirer.alias.AliasList;
import io.github.dsheirer.alias.AliasModel;
import io.github.dsheirer.audio.AudioSegment;
import io.github.dsheirer.audio.broadcast.AbstractAudioBroadcaster;
import io.github.dsheirer.audio.broadcast.AudioRecording;
import io.github.dsheirer.audio.broadcast.BroadcastEvent;
import io.github.dsheirer.audio.broadcast.BroadcastState;
import io.github.dsheirer.audio.broadcast.activity.StreamStatus;
import io.github.dsheirer.audio.broadcast.rdioscanner.FormField;
import io.github.dsheirer.audio.broadcast.rdioscanner.RdioScannerBuilder;
import io.github.dsheirer.identifier.Identifier;
import io.github.dsheirer.identifier.IdentifierClass;
import io.github.dsheirer.identifier.IdentifierCollection;
import io.github.dsheirer.identifier.Role;
import io.github.dsheirer.identifier.configuration.ConfigurationLongIdentifier;
import io.github.dsheirer.identifier.Form;
import io.github.dsheirer.identifier.patch.PatchGroup;
import io.github.dsheirer.identifier.patch.PatchGroupIdentifier;
import io.github.dsheirer.identifier.radio.RadioIdentifier;
import io.github.dsheirer.gui.playlist.radioreference.RadioReferenceDecoder;
import io.github.dsheirer.settings.Settings;
import io.github.dsheirer.identifier.talkgroup.TalkgroupIdentifier;
import io.github.dsheirer.util.ThreadPool;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Holds a finished recording until Thinline Radio asks this site to upload it.
 */
public class ThinlineRadioCoreBroadcaster extends AbstractAudioBroadcaster<ThinlineRadioCoreConfiguration> implements io.github.dsheirer.audio.broadcast.CoreCallListener
{
    private static final Logger mLog = LoggerFactory.getLogger(ThinlineRadioCoreBroadcaster.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String CALL_UPLOAD_PATH = "/api/call-upload";
    private static final Consumer<JsonNode> COMMANDS = ThinlineRadioCoreBroadcaster::dispatchCommand;
    private static final Map<String, ThinlineRadioCoreBroadcaster> BY_RECORDING = new ConcurrentHashMap<>();
    private static final java.util.Set<ThinlineRadioCoreBroadcaster> LIVE = ConcurrentHashMap.newKeySet();

    private final AliasModel mAliasModel;
    private final Settings mSettings;
    // Both attempts together stay under the server's 15 second wait for a requested upload.
    private static final int UPLOAD_ATTEMPTS = 2;
    private static final Duration UPLOAD_TIMEOUT = Duration.ofSeconds(6);
    // A channel that falls behind can leave a segment that never completes or drops. Its call.started would hold
    // the talkgroup on the server, so a segment with no audio for this long is cancelled.
    static final long LOST_SEGMENT_MS = 30_000;
    // After reconnect (or a quiet stretch), held copies the server never asked for are uploaded as
    // past/fallback intake with their original air time so listeners still hear them in order.
    static final long PAST_FLUSH_MS = 25_000;
    private static final long MAINTENANCE_INTERVAL_SECONDS = 5;

    private final HttpClient mHttpClient = newHttpClient();
    private final Map<AudioSegment, String> mStarted = new ConcurrentHashMap<>();
    private final Map<String, Held> mHeld = new ConcurrentHashMap<>();
    private final AtomicBoolean mRunning = new AtomicBoolean();
    private final AtomicBoolean mStopped = new AtomicBoolean();
    private ScheduledFuture<?> mMaintenance;
    private final Runnable mOnReady = this::announce;
    // Do not HTTP-flush on a blip: that races reconnect, gets 401 from the site key, and leaves
    // recordings stuck PENDING with no call.ready. Hold them for announce() / past flush instead.
    private final Runnable mOnClosed = this::onSocketClosed;
    private final ThinlineRadioEndpoint mEndpoint = new ThinlineRadioEndpoint(COMMANDS, mOnReady, mOnClosed);

    private enum Stage
    {
        HELD,
        UPLOADING,
        DONE
    }

    private static final class Held
    {
        private final AudioRecording recording;
        private final String talkgroup;
        private final String radioId;
        private final long frequency;
        private final String patches;
        private final int quality;
        private final int frames;
        private volatile Stage stage = Stage.HELD;
        private volatile long heldAt = System.currentTimeMillis();

        private Held(AudioRecording recording, String talkgroup, String radioId, long frequency, String patches)
        {
            this.recording = recording;
            this.talkgroup = talkgroup;
            this.radioId = radioId;
            this.frequency = frequency;
            this.patches = patches;
            AudioSegment segment = recording.getSourceSegment();
            this.quality = segment == null ? -1 : segment.getVoiceQuality();
            this.frames = segment == null ? 0 : segment.getVoiceFrameCount();
        }
    }

    public ThinlineRadioCoreBroadcaster(ThinlineRadioCoreConfiguration configuration, AliasModel aliasModel,
                                        Settings settings)
    {
        super(configuration);
        mAliasModel = aliasModel;
        mSettings = settings;
    }

    @Override
    public void start()
    {
        if(mStopped.get())
        {
            return;
        }
        if(siteKey().isBlank())
        {
            mLog.warn("Thinline Radio Core [{}] missing site key", getBroadcastConfiguration().getName());
            mRunning.set(false);
            setBroadcastState(BroadcastState.CONFIGURATION_ERROR);
            return;
        }
        mRunning.set(true);
        LIVE.add(this);
        setBroadcastState(BroadcastState.CONNECTING);
        mLog.info("Thinline Radio Core [{}] starting system={}", getBroadcastConfiguration().getName(),
            getBroadcastConfiguration().getSystemID());
        connect();
        mMaintenance = ThreadPool.SCHEDULED.scheduleAtFixedRate(this::cancelLostStarts, MAINTENANCE_INTERVAL_SECONDS,
            MAINTENANCE_INTERVAL_SECONDS, TimeUnit.SECONDS);
    }

    @Override
    public void stop()
    {
        if(!mStopped.compareAndSet(false, true))
        {
            return;
        }
        mRunning.set(false);
        LIVE.remove(this);
        if(mMaintenance != null)
        {
            mMaintenance.cancel(false);
            mMaintenance = null;
        }
        // Uploading here used to run on the window thread. Switching the stream calls stop() from
        // that thread, and each held file is a blocking HTTP post, so the window froze and died.
        List<String> pending = List.copyOf(mHeld.keySet());
        mLog.info("Thinline Radio Core [{}] stopping held={} inProgress={}", getBroadcastConfiguration().getName(),
            pending.size(), mStarted.size());
        for(String recordingId: List.copyOf(mStarted.values()))
        {
            sendCancelled(recordingId);
        }
        mStarted.clear();
        sendBye();
        mEndpoint.close();
        setBroadcastState(BroadcastState.DISCONNECTED);
        if(!pending.isEmpty())
        {
            ThreadPool.CACHED.submit(() -> {
                for(String recordingId: pending)
                {
                    upload(recordingId);
                }
            });
        }
    }

    @Override
    public void dispose()
    {
        stop();
    }

    @Override
    public int getAudioQueueSize()
    {
        return mHeld.size();
    }

    /**
     * A call has started on a channel that streams to this configuration.
     */
    public void callStarted(AudioSegment segment)
    {
        if(!mRunning.get() || segment == null || mStarted.containsKey(segment))
        {
            return;
        }

        String recordingId = UUID.randomUUID().toString();
        mStarted.put(segment, recordingId);
        BY_RECORDING.put(recordingId, this);
        connect();
        if(!mEndpoint.isReady())
        {
            return;
        }

        ObjectNode body = baseReport("call.started", recordingId, segment.getIdentifierCollection(),
            segment.getStartTimestamp(), 0);
        mEndpoint.send(body);
    }

    /**
     * The segment ended without a recording.
     */
    public void callDropped(AudioSegment segment)
    {
        String recordingId = mStarted.remove(segment);
        if(recordingId == null)
        {
            return;
        }
        BY_RECORDING.remove(recordingId);
        mLog.info("Thinline Radio Core [{}] call cancelled recordingId={} tg={}",
            getBroadcastConfiguration().getName(), recordingId, talkgroup(segment.getIdentifierCollection()));
        sendCancelled(recordingId);
    }

    /**
     * Cancels announced calls whose segment stopped getting audio without completing or dropping.
     */
    void cancelLostStarts()
    {
        try
        {
            long now = System.currentTimeMillis();
            for(Map.Entry<AudioSegment, String> entry: List.copyOf(mStarted.entrySet()))
            {
                AudioSegment segment = entry.getKey();
                if(segmentLost(segment.getEndTimestamp(), now) && mStarted.remove(segment, entry.getValue()))
                {
                    BY_RECORDING.remove(entry.getValue());
                    mLog.warn("Thinline Radio Core [{}] call cancelled, no audio for {}ms recordingId={} tg={} complete={}",
                        getBroadcastConfiguration().getName(), now - segment.getEndTimestamp(), entry.getValue(),
                        talkgroup(segment.getIdentifierCollection()), segment.isComplete());
                    sendCancelled(entry.getValue());
                }
            }
            flushAgedHeld(now);
        }
        catch(Throwable t)
        {
            mLog.warn("Thinline Radio Core lost call check failed", t);
        }
    }

    static boolean segmentLost(long lastAudio, long now)
    {
        return lastAudio > 0 && now - lastAudio >= LOST_SEGMENT_MS;
    }

    @Override
    public void receive(AudioRecording audioRecording)
    {
        if(audioRecording == null)
        {
            return;
        }

        String recordingId = mStarted.remove(audioRecording.getSourceSegment());
        if(recordingId == null)
        {
            recordingId = UUID.randomUUID().toString();
        }

        String talkgroup = talkgroup(audioRecording.getIdentifierCollection());
        String radioId = radioId(audioRecording.getIdentifierCollection());
        long frequency = frequency(audioRecording.getIdentifierCollection());
        String patches = patches(audioRecording.getIdentifierCollection());
        Held held = new Held(audioRecording, talkgroup, radioId, frequency, patches);
        mHeld.put(recordingId, held);
        BY_RECORDING.put(recordingId, this);
        connect();

        if(!mEndpoint.isReady())
        {
            audioRecording.setStatus(this, StreamStatus.PENDING,
                "Waiting for Thinline Radio to connect (" + getBroadcastState() + ")");
            mLog.warn("Thinline Radio Core [{}] holding call offline recordingId={} tg={} radio={} durationMs={}",
                getBroadcastConfiguration().getName(), recordingId, talkgroup, radioId,
                audioRecording.getRecordingLength());
            return;
        }

        audioRecording.setStatus(this, StreamStatus.PENDING, null);
        mLog.info("Thinline Radio Core [{}] call ready recordingId={} tg={} radio={} durationMs={} quality={}",
            getBroadcastConfiguration().getName(), recordingId, talkgroup, radioId,
            audioRecording.getRecordingLength(), held.quality);
        mEndpoint.send(readyReport(recordingId, held));
    }

    private ObjectNode readyReport(String recordingId, Held held)
    {
        ObjectNode body = MAPPER.createObjectNode();
        body.put("type", "call.ready");
        body.put("recordingId", recordingId);
        body.put("system", getBroadcastConfiguration().getSystemID());
        body.put("talkgroup", parseInt(held.talkgroup));
        body.put("radioId", parseInt(held.radioId));
        body.put("frequency", held.frequency);
        body.put("start", held.recording.getStartTime());
        body.put("duration", held.recording.getRecordingLength());
        body.set("patches", patchArray(held.patches));
        if(held.quality >= 0)
        {
            body.put("quality", held.quality);
            body.put("frames", held.frames);
        }
        return body;
    }

    private void connect()
    {
        ThinlineRadioCoreConfiguration configuration = getBroadcastConfiguration();
        mEndpoint.ensure(socketUrl(serverHost()), siteKey());
    }

    /**
     * Websocket dropped. Keep held recordings for reconnect — do not HTTP-upload them here.
     * A site/Core key only uploads when the server asks (or as past/fallback after Core settles).
     */
    private void onSocketClosed()
    {
        int held = 0;
        for(Held pending: mHeld.values())
        {
            if(pending.stage == Stage.DONE)
            {
                continue;
            }
            pending.stage = Stage.HELD;
            pending.heldAt = System.currentTimeMillis();
            pending.recording.setStatus(this, StreamStatus.PENDING,
                "Waiting for Thinline Radio to connect (" + getBroadcastState() + ")");
            held++;
        }
        if(held > 0)
        {
            mLog.info("Thinline Radio Core [{}] socket closed, holding {} for reconnect",
                getBroadcastConfiguration().getName(), held);
        }
    }

    /**
     * Uploads held copies the server never asked for after PAST_FLUSH_MS so a reconnect
     * backlog is still ingested as past calls (original air time) instead of sticking PENDING.
     */
    private void flushAgedHeld(long now)
    {
        if(!mEndpoint.isReady() || !mRunning.get())
        {
            return;
        }
        for(Map.Entry<String, Held> entry: List.copyOf(mHeld.entrySet()))
        {
            Held held = entry.getValue();
            long ageMs = now - held.heldAt;
            if(held.stage != Stage.HELD || ageMs < PAST_FLUSH_MS)
            {
                continue;
            }
            held.heldAt = now;
            String recordingId = entry.getKey();
            mLog.info("Thinline Radio Core [{}] past flush recordingId={} tg={} ageMs={}",
                getBroadcastConfiguration().getName(), recordingId, held.talkgroup, ageMs);
            ThreadPool.CACHED.submit(() -> upload(recordingId));
        }
    }

    /** Best-effort flush when this stream is stopped (socket may already be down). */
    private void uploadHeld()
    {
        for(String recordingId: List.copyOf(mHeld.keySet()))
        {
            upload(recordingId);
        }
    }

    private void announce()
    {
        if(!mRunning.get())
        {
            return;
        }
        setBroadcastState(BroadcastState.CONNECTED);
        mLog.info("Thinline Radio Core [{}] connected system={} held={} inProgress={}",
            getBroadcastConfiguration().getName(), getBroadcastConfiguration().getSystemID(),
            mHeld.size(), mStarted.size());
        ObjectNode hello = MAPPER.createObjectNode();
        hello.put("type", "core.hello");
        hello.put("system", getBroadcastConfiguration().getSystemID());
        mEndpoint.send(hello);
        for(Map.Entry<AudioSegment, String> entry: mStarted.entrySet())
        {
            AudioSegment segment = entry.getKey();
            ObjectNode started = baseReport("call.started", entry.getValue(), segment.getIdentifierCollection(),
                segment.getStartTimestamp(), 0);
            mEndpoint.send(started);
        }
        // Reset the past-flush clock so Core can ask or discard before we HTTP-upload.
        long now = System.currentTimeMillis();
        for(Map.Entry<String, Held> entry: mHeld.entrySet())
        {
            if(entry.getValue().stage == Stage.HELD)
            {
                entry.getValue().heldAt = now;
                mEndpoint.send(readyReport(entry.getKey(), entry.getValue()));
            }
        }
    }

    private void sendBye()
    {
        ObjectNode bye = MAPPER.createObjectNode();
        bye.put("type", "core.bye");
        bye.put("system", getBroadcastConfiguration().getSystemID());
        mEndpoint.send(bye);
    }

    private void sendCancelled(String recordingId)
    {
        ObjectNode body = MAPPER.createObjectNode();
        body.put("type", "call.cancelled");
        body.put("recordingId", recordingId);
        body.put("system", getBroadcastConfiguration().getSystemID());
        mEndpoint.send(body);
    }

    private static void dispatchCommand(JsonNode command)
    {
        String name = command.path("command").asText("");
        if(!"uploadCall".equals(name) && !"discardCall".equals(name))
        {
            return;
        }

        String recordingId = command.path("recordingId").asText("");
        ThinlineRadioCoreBroadcaster broadcaster = BY_RECORDING.get(recordingId);
        if(broadcaster != null)
        {
            broadcaster.onCommand(command);
            return;
        }

        for(ThinlineRadioCoreBroadcaster candidate: LIVE)
        {
            candidate.reply(command, false, "Recording is not held");
            return;
        }
    }

    private void reply(JsonNode command, boolean ok, String error)
    {
        ObjectNode result = MAPPER.createObjectNode();
        result.put("type", "result");
        result.put("id", command.path("id").asText(""));
        result.put("ok", ok);
        result.put("error", error);
        mEndpoint.send(result);
    }

    private void onCommand(JsonNode command)
    {
        String name = command.path("command").asText("");
        String recordingId = command.path("recordingId").asText("");
        boolean ok = false;
        String error = "";
        if("uploadCall".equals(name))
        {
            ok = mHeld.containsKey(recordingId);
            if(ok)
            {
                mLog.info("Thinline Radio Core [{}] upload requested recordingId={}",
                    getBroadcastConfiguration().getName(), recordingId);
                ThreadPool.CACHED.submit(() -> upload(recordingId));
            }
            else
            {
                error = "Recording is not held";
                mLog.warn("Thinline Radio Core [{}] upload requested but not held recordingId={}",
                    getBroadcastConfiguration().getName(), recordingId);
            }
        }
        else if("discardCall".equals(name))
        {
            Held discarded = mHeld.get(recordingId);
            ok = discard(recordingId);
            if(ok)
            {
                mLog.info("Thinline Radio Core [{}] discard recordingId={} tg={}",
                    getBroadcastConfiguration().getName(), recordingId,
                    discarded == null ? "?" : discarded.talkgroup);
            }
            else
            {
                error = "Recording is not held";
                mLog.warn("Thinline Radio Core [{}] discard requested but not held recordingId={}",
                    getBroadcastConfiguration().getName(), recordingId);
            }
        }
        else
        {
            return;
        }

        reply(command, ok, error);
    }

    private boolean discard(String recordingId)
    {
        Held held = mHeld.remove(recordingId);
        BY_RECORDING.remove(recordingId);
        if(held == null)
        {
            return false;
        }
        held.stage = Stage.DONE;
        held.recording.setStatus(this, StreamStatus.DUPLICATE, "Thinline Radio kept another copy of this call");
        return true;
    }

    private void upload(String recordingId)
    {
        Held held = mHeld.get(recordingId);
        if(held == null)
        {
            return;
        }
        synchronized(held)
        {
            if(held.stage != Stage.HELD)
            {
                return;
            }
            held.stage = Stage.UPLOADING;
        }
        held.recording.setStatus(this, StreamStatus.UPLOADING, null);

        byte[] audio = null;
        try
        {
            audio = Files.readAllBytes(held.recording.getPath());
        }
        catch(Exception e)
        {
            mLog.warn("Thinline Radio Core [{}] upload failed reading file recordingId={} tg={}: {}",
                getBroadcastConfiguration().getName(), recordingId, held.talkgroup, e.toString());
        }

        for(int attempt = 1; audio != null && attempt <= UPLOAD_ATTEMPTS; attempt++)
        {
            // A pooled connection the network silently dropped hangs until the timeout, so the
            // retry goes out on a new connection.
            HttpClient client = attempt == 1 ? mHttpClient : newHttpClient();
            try
            {
                HttpResponse<String> response = client.send(uploadRequest(recordingId, held, audio),
                    HttpResponse.BodyHandlers.ofString());
                if(response.statusCode() == 200 && response.body() != null &&
                    response.body().contains("Call imported successfully."))
                {
                    incrementStreamedAudioCount();
                    broadcast(new BroadcastEvent(this, BroadcastEvent.Event.BROADCASTER_STREAMED_COUNT_CHANGE));
                    mLog.info("Thinline Radio Core [{}] upload ok recordingId={} tg={} radio={} bytes={}",
                        getBroadcastConfiguration().getName(), recordingId, held.talkgroup, held.radioId,
                        audio.length);
                    finish(recordingId, held);
                    return;
                }

                mLog.warn("Thinline Radio Core [{}] upload failed recordingId={} tg={} status={} body={}",
                    getBroadcastConfiguration().getName(), recordingId, held.talkgroup, response.statusCode(),
                    response.body());
                // Site key rejected an unsolicited upload while Core still owns the call — keep
                // holding and re-announce so reconnect / ask can finish instead of sticky PENDING.
                if(response.statusCode() == 401)
                {
                    held.stage = Stage.HELD;
                    held.heldAt = System.currentTimeMillis();
                    held.recording.setStatus(this, StreamStatus.PENDING, "Waiting for Thinline Radio");
                    if(mEndpoint.isReady())
                    {
                        mEndpoint.send(readyReport(recordingId, held));
                    }
                    return;
                }
                if(response.statusCode() < 500)
                {
                    break;
                }
            }
            catch(InterruptedException e)
            {
                Thread.currentThread().interrupt();
                mLog.warn("Thinline Radio Core [{}] upload interrupted recordingId={} tg={}",
                    getBroadcastConfiguration().getName(), recordingId, held.talkgroup);
                break;
            }
            catch(Exception e)
            {
                mLog.warn("Thinline Radio Core [{}] upload failed recordingId={} tg={} attempt {}/{}: {}",
                    getBroadcastConfiguration().getName(), recordingId, held.talkgroup, attempt, UPLOAD_ATTEMPTS,
                    e.toString());
            }
            finally
            {
                if(client != mHttpClient)
                {
                    client.close();
                }
            }
        }

        incrementErrorAudioCount();
        broadcast(new BroadcastEvent(this, BroadcastEvent.Event.BROADCASTER_ERROR_COUNT_CHANGE));
        held.stage = Stage.HELD;
        held.heldAt = System.currentTimeMillis();
        // PENDING (not ERROR): a final status would release the recording file while Core still holds it.
        held.recording.setStatus(this, StreamStatus.PENDING, "Upload failed - waiting for Thinline Radio");
        mLog.warn("Thinline Radio Core [{}] upload gave up recordingId={} tg={} - notifying server",
            getBroadcastConfiguration().getName(), recordingId, held.talkgroup);
        if(mEndpoint.isReady())
        {
            sendUploadFailed(recordingId);
            mEndpoint.send(readyReport(recordingId, held));
        }
    }

    private HttpRequest uploadRequest(String recordingId, Held held, byte[] audio)
    {
        RdioScannerBuilder body = new RdioScannerBuilder();
        body.addPart(FormField.KEY, siteKey())
            .addPart(FormField.SYSTEM, getBroadcastConfiguration().getSystemID())
            .addPart(FormField.TALKGROUP_ID, held.talkgroup)
            .addPart(FormField.SOURCE, held.radioId)
            .addPart(FormField.FREQUENCY, held.frequency)
            .addPart(FormField.DATE_TIME, String.valueOf(held.recording.getStartTime()))
            .addPart(FormField.DURATION, String.valueOf(held.recording.getRecordingLength()))
            .addPart(FormField.RECORDING_ID, recordingId)
            .addPart(FormField.PATCHES, held.patches)
            .addAudioName(held.recording.getPath().getFileName().toString())
            .addFile(audio);

        return HttpRequest.newBuilder()
            .uri(URI.create(uploadUrl(serverHost())))
            .header("Content-Type", "multipart/form-data; boundary=" + body.getBoundary())
            .header("User-Agent", "sdrtrunk")
            .timeout(UPLOAD_TIMEOUT)
            .POST(body.build())
            .build();
    }

    private static HttpClient newHttpClient()
    {
        return HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
    }

    /**
     * Tells the server this site could not upload the recording, so it asks another site's copy.
     */
    private void sendUploadFailed(String recordingId)
    {
        if(!mEndpoint.isReady())
        {
            return;
        }
        ObjectNode body = MAPPER.createObjectNode();
        body.put("type", "call.uploadFailed");
        body.put("recordingId", recordingId);
        body.put("system", getBroadcastConfiguration().getSystemID());
        mEndpoint.send(body);
    }

    private void finish(String recordingId, Held held)
    {
        held.stage = Stage.DONE;
        mHeld.remove(recordingId);
        BY_RECORDING.remove(recordingId);
        // SENT is final and releases the recording for deletion.
        held.recording.setStatus(this, StreamStatus.SENT, null);
    }

    private ObjectNode baseReport(String type, String recordingId, IdentifierCollection identifiers, long start, long duration)
    {
        ObjectNode body = MAPPER.createObjectNode();
        body.put("type", type);
        body.put("recordingId", recordingId);
        body.put("system", getBroadcastConfiguration().getSystemID());
        body.put("talkgroup", parseInt(talkgroup(identifiers)));
        body.put("radioId", parseInt(radioId(identifiers)));
        body.put("frequency", frequency(identifiers));
        body.put("start", start);
        body.put("duration", duration);
        body.set("patches", patchArray(patches(identifiers)));
        return body;
    }

    private ArrayNode patchArray(String patches)
    {
        ArrayNode array = MAPPER.createArrayNode();
        if(patches == null || patches.isBlank() || "[]".equals(patches))
        {
            return array;
        }
        String trimmed = patches.trim();
        if(trimmed.startsWith("["))
        {
            trimmed = trimmed.substring(1);
        }
        if(trimmed.endsWith("]"))
        {
            trimmed = trimmed.substring(0, trimmed.length() - 1);
        }
        for(String part: trimmed.split(","))
        {
            int value = parseInt(part.trim());
            if(value > 0)
            {
                array.add(value);
            }
        }
        return array;
    }

    private String talkgroup(IdentifierCollection identifiers)
    {
        if(identifiers == null)
        {
            return "0";
        }
        Identifier identifier = identifiers.getToIdentifier();
        if(identifier == null)
        {
            return "0";
        }
        if(mAliasModel != null)
        {
            AliasList aliasList = mAliasModel.getAliasList(identifiers);
            if(aliasList != null)
            {
                List<Alias> aliases = aliasList.getAliases(identifier);
                Optional<Alias> streamAs = aliases.stream().filter(alias -> alias.getStreamTalkgroupAlias() != null).findFirst();
                if(streamAs.isPresent())
                {
                    return String.valueOf(streamAs.get().getStreamTalkgroupAlias().getValue());
                }
            }
        }
        if(identifier instanceof PatchGroupIdentifier patchGroupIdentifier)
        {
            return patchGroupIdentifier.getValue().getPatchGroup().getValue().toString();
        }
        if(identifier instanceof TalkgroupIdentifier talkgroupIdentifier)
        {
            return String.valueOf(RadioReferenceDecoder.convertToRadioReferenceTalkgroup(
                talkgroupIdentifier.getValue(), talkgroupIdentifier.getProtocol()));
        }
        if(identifier instanceof RadioIdentifier radioIdentifier)
        {
            return radioIdentifier.getValue().toString();
        }
        return "0";
    }

    private static String radioId(IdentifierCollection identifiers)
    {
        if(identifiers == null)
        {
            return "0";
        }
        for(Identifier identifier: identifiers.getIdentifiers(Role.FROM))
        {
            if(identifier instanceof RadioIdentifier radioIdentifier)
            {
                return radioIdentifier.getValue().toString();
            }
        }
        return "0";
    }

    private static long frequency(IdentifierCollection identifiers)
    {
        if(identifiers == null)
        {
            return 0;
        }
        Identifier identifier = identifiers.getIdentifier(IdentifierClass.CONFIGURATION, Form.CHANNEL_FREQUENCY, Role.ANY);
        if(identifier instanceof ConfigurationLongIdentifier configurationLongIdentifier &&
            configurationLongIdentifier.getValue() != null)
        {
            return configurationLongIdentifier.getValue();
        }
        return 0;
    }

    private static String patches(IdentifierCollection identifiers)
    {
        if(identifiers == null || !(identifiers.getToIdentifier() instanceof PatchGroupIdentifier patchGroupIdentifier))
        {
            return "[]";
        }
        PatchGroup patchGroup = patchGroupIdentifier.getValue();
        StringBuilder builder = new StringBuilder();
        builder.append("[").append(patchGroup.getPatchGroup().getValue());
        for(TalkgroupIdentifier patched: patchGroup.getPatchedTalkgroupIdentifiers())
        {
            builder.append(",").append(patched.getValue());
        }
        for(RadioIdentifier patched: patchGroup.getPatchedRadioIdentifiers())
        {
            builder.append(",").append(patched.getValue());
        }
        builder.append("]");
        return builder.toString();
    }

    private static int parseInt(String value)
    {
        try
        {
            return Integer.parseInt(value.trim());
        }
        catch(Exception e)
        {
            return 0;
        }
    }

    private String siteKey()
    {
        if(mSettings == null)
        {
            return "";
        }
        String key = mSettings.getThinlineRadioSettings().getApiKey();
        return key == null ? "" : key.trim();
    }

    private String serverHost()
    {
        String preference = mSettings == null ? "" : mSettings.getThinlineRadioSettings().getUrl();
        if(preference != null && !preference.isBlank())
        {
            return preference;
        }
        String host = getBroadcastConfiguration().getHost();
        return host == null ? "" : host;
    }

    private static String uploadUrl(String host)
    {
        String base = strip(host);
        return base + CALL_UPLOAD_PATH;
    }

    static String socketUrl(String host)
    {
        String base = strip(host);
        if(base.startsWith("https://"))
        {
            return "wss://" + base.substring("https://".length()) + "/api/sdrtrunk";
        }
        if(base.startsWith("http://"))
        {
            return "ws://" + base.substring("http://".length()) + "/api/sdrtrunk";
        }
        return base;
    }

    private static String strip(String host)
    {
        if(host == null)
        {
            return "";
        }
        String trimmed = host.trim();
        if(trimmed.endsWith(CALL_UPLOAD_PATH))
        {
            trimmed = trimmed.substring(0, trimmed.length() - CALL_UPLOAD_PATH.length());
        }
        while(trimmed.endsWith("/"))
        {
            trimmed = trimmed.substring(0, trimmed.length() - 1);
        }
        return trimmed;
    }
}
