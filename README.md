# Pulse · Team Drizzle

A trustworthy, real-time data platform for wearable devices, built for the Northeastern Experience
Expo, Fall 2026, with industry partner Rahul Suryodai (Meta).

Pulse reads telemetry from a wearable-device emulator, checks every event, keeps bad events in a
dead-letter queue where they can be inspected and replayed, stores history, and shows a live view.
The whole stack runs with Docker Compose.
