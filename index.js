const http = require('http');
const express = require('express');
const { Server } = require('socket.io');

const PORT = process.env.PORT || 5555;
const DOCTORS_ROOM = 'doctors';
const PATIENT_ROOM_PREFIX = 'patient_';
const HEARTBEAT_CHECK_MS = 1000;
const STREAM_STALE_MS = 2000;

const app = express();
app.get('/health', (_req, res) => {
    const patientIds = Array.from(activePatients.keys());
    res.json({ status: 'ok', uptime: process.uptime(), activePatients: activePatients.size, patientIds });
});

// Lightweight REST list for doctor web UI bootstrap.
app.get('/patients', (_req, res) => {
    res.json({ patients: activePatientList() });
});

const server = http.createServer(app);
const io = new Server(server, {
    // Favor websockets and disable compression to cut relay latency.
    transports: ['websocket'],
    perMessageDeflate: false,
    // Allow large-ish batches while keeping a guardrail.
    maxHttpBufferSize: 1e7,
});

// patientId -> { socketId, metadata, lastSeen }
const activePatients = new Map();

const patientRoom = (patientId) => `${PATIENT_ROOM_PREFIX}${patientId}`;
const activePatientList = () => Array.from(activePatients.entries()).map(([patientId, entry]) => ({
    patient_id: patientId,
    metadata: entry.metadata,
}));

const notifyDoctorsOfList = () => {
    io.to(DOCTORS_ROOM).emit('list_updated', activePatientList());
};

io.on('connection', (socket) => {
    // Default every new socket to doctor role to auto-populate dashboards on connect.
    socket.data.role = 'doctor';
    socket.join(DOCTORS_ROOM);
    socket.emit('active_patients', activePatientList());

    // Explicit doctor-ready hook for web clients that want to pull after connect.
    socket.on('doctor_ready', () => {
        socket.data.role = 'doctor';
        socket.join(DOCTORS_ROOM);
        socket.emit('active_patients', activePatientList());
    });

    // Patient registration entry point.
    socket.on('register_patient', (payload = {}) => {
        const { patient_id: rawId, metadata = {} } = payload;
        const patientId = rawId ?? metadata.patient_id;
        if (!patientId) {
            socket.emit('register_error', { message: 'patient_id is required' });
            return;
        }

        socket.data.role = 'patient';
        socket.data.patientId = patientId;
        socket.leave(DOCTORS_ROOM);
        socket.join(patientRoom(patientId));

        const mergedMetadata = {
            SampleRate: 250,
            Lead: 'I',
            ...metadata,
        };

        activePatients.set(patientId, {
            socketId: socket.id,
            metadata: mergedMetadata,
            lastSeen: Date.now(),
        });

        socket.emit('patient_registered', { patient_id: patientId, metadata: mergedMetadata });
        notifyDoctorsOfList();
    });

    // Pass-through raw ECG payloads; payload may be ArrayBuffer/Buffer/int array.
    socket.on('ecg_raw_payload', (payload) => {
        const patientId = socket.data.patientId;
        if (!patientId) {
            socket.emit('relay_error', { message: 'patient not registered' });
            return;
        }

        const entry = activePatients.get(patientId);
        if (entry) {
            entry.lastSeen = Date.now();
        }

        socket.to(patientRoom(patientId)).emit('ecg_raw_payload', payload);
    });

    // Doctor subscribes to a patient stream; ensure prior patient rooms are left.
    socket.on('doctor_subscribe', (payload) => {
        const patientId = typeof payload === 'object' && payload !== null ? payload.patient_id ?? payload.patientId : payload;
        if (!patientId) {
            socket.emit('subscribe_error', { message: 'patient_id is required' });
            return;
        }

        socket.data.role = 'doctor';
        socket.join(DOCTORS_ROOM);

        // Leave any previous patient rooms before joining the new one.
        for (const room of socket.rooms) {
            if (room.startsWith(PATIENT_ROOM_PREFIX)) {
                socket.leave(room);
            }
        }

        socket.join(patientRoom(patientId));

        const entry = activePatients.get(patientId);
        if (entry) {
            // Send metadata ahead of live data batches so dashboards can prep UI.
            socket.emit('patient_metadata', { patient_id: patientId, metadata: entry.metadata });
        } else {
            socket.emit('patient_metadata', { patient_id: patientId, missing: true });
        }
    });

    socket.on('get_active_patients', () => {
        socket.data.role = socket.data.role || 'doctor';
        socket.join(DOCTORS_ROOM);
        socket.emit('active_patients', activePatientList());
    });

    socket.on('disconnect', () => {
        if (socket.data.role === 'patient' && socket.data.patientId) {
            const patientId = socket.data.patientId;
            activePatients.delete(patientId);
            io.to(patientRoom(patientId)).emit('patient_disconnected', { patient_id: patientId });
            notifyDoctorsOfList();
        }
    });
});

// Simple heartbeat watchdog to prune frozen streams.
setInterval(() => {
    const now = Date.now();
    let rosterChanged = false;

    for (const [patientId, entry] of activePatients.entries()) {
        if (now - entry.lastSeen > STREAM_STALE_MS) {
            activePatients.delete(patientId);
            rosterChanged = true;
            io.to(patientRoom(patientId)).emit('stream_stalled', { patient_id: patientId });
            io.to(DOCTORS_ROOM).emit('stream_stalled', { patient_id: patientId });
        }
    }

    if (rosterChanged) {
        notifyDoctorsOfList();
    }
}, HEARTBEAT_CHECK_MS);

server.listen(PORT, () => {
    // eslint-disable-next-line no-console
    console.log(`ECG relay listening on port ${PORT}`);
});
