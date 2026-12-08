package io.kinetiq.job;

import java.util.UUID;

record Job(UUID id, String fixtureId, String state) {}
