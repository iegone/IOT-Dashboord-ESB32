require('dotenv').config();
const express = require('express');
const bodyParser = require('body-parser');
const axios = require('axios');
const fs = require('fs');
const path = require('path');

const app = express();
app.use(bodyParser.json());

const PORT = process.env.PORT || 3000;

// Load user mapping
const USERS_FILE = path.join(__dirname, 'users.json');
let usersMap = {};
if (fs.existsSync(USERS_FILE)) {
    try {
        usersMap = JSON.parse(fs.readFileSync(USERS_FILE, 'utf8'));
    } catch (e) {
        console.error('Failed to parse users.json', e);
    }
} else {
    // Default example
    usersMap = {
        "1": "Ahmed",
        "2": "Ali"
    };
    fs.writeFileSync(USERS_FILE, JSON.stringify(usersMap, null, 2));
}

// In-memory configuration matching what ESP32 used to have
const config = {
    whatsappUrl: process.env.WA_URL || 'https://wa.iegone.com/admin/api/messages/send',
    whatsappKey: process.env.WA_KEY || 'Aa3310Aa', // Replace in production using .env
    whatsappAccountId: process.env.WA_ACC || 'backend-test-1769789982',
    whatsappTo: process.env.WA_TO || '109367483437306@lid',
    n8nWebhookUrl: process.env.N8N_URL || '' // Add your n8n URL here or in .env
};

function getEmployeeName(userId) {
    return usersMap[userId] || `User-${userId}`;
}

// ---------------------------------------------------------
// API endpoints for ESP32
// ---------------------------------------------------------

// 1. Unified Event Webhook
app.post('/api/events', async (req, res) => {
    const { device, reader_id, user_id, bits, payload } = req.body;

    if (!reader_id || !user_id) {
        return res.status(400).json({ error: 'Missing required fields' });
    }

    const eventType = reader_id === 1 ? 'out' : 'in';
    const employeeName = getEmployeeName(user_id);
    const timestamp = new Date().toISOString();

    console.log(`[EVENT] ${employeeName} (ID:${user_id}) just went ${eventType.toUpperCase()} at ${timestamp}`);

    // Respond immediately to ESP32 to free it up
    res.json({ ok: true, message: 'Event received' });

    // Build standard payload
    const standardPayload = {
        device: device || 'gate-a',
        event_type: eventType,
        user_id,
        employee_name: employeeName,
        timestamp,
        wiegand_bits: bits,
        wiegand_payload: payload,
    };

    // --- Dispatch to WhatsApp ---
    if (config.whatsappUrl && config.whatsappKey) {
        const message = `user-${user_id}\n${employeeName}\n${eventType === 'in' ? 'in the office now' : 'left the office'}\ntime:${timestamp}`;
        try {
            await axios.post(config.whatsappUrl, {
                accountId: config.whatsappAccountId,
                to: config.whatsappTo,
                message: message
            }, {
                headers: { 'x-api-key': config.whatsappKey }
            });
            console.log(`[WhatsApp] Sent successfully for ${employeeName}`);
        } catch (error) {
            console.error(`[WhatsApp] Failed:`, error.message);
        }
    }

    // --- Dispatch to n8n / other webhooks ---
    if (config.n8nWebhookUrl) {
        try {
            await axios.post(config.n8nWebhookUrl, standardPayload);
            console.log(`[n8n] Pushed successfully for ${employeeName}`);
        } catch (error) {
            console.error(`[n8n] Failed:`, error.message);
        }
    }
});


// ---------------------------------------------------------
// Admin API endpoints (For managing the backend itself)
// ---------------------------------------------------------

// Update User Mapping
app.post('/admin/users', (req, res) => {
    const newMap = req.body;
    if (typeof newMap !== 'object') {
        return res.status(400).json({ error: 'Must be a JSON object mapping IDs to Strings' });
    }
    usersMap = { ...usersMap, ...newMap };
    fs.writeFileSync(USERS_FILE, JSON.stringify(usersMap, null, 2));
    res.json({ ok: true, message: 'Users map updated', mapping: usersMap });
});

app.get('/admin/users', (req, res) => {
    res.json(usersMap);
});


app.listen(PORT, () => {
    console.log(`[Server] Running on http://localhost:${PORT}`);
    console.log(`[Server] Ready to receive ESP32 events at POST /api/events`);
});
