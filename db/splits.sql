-- Explicit split points for the orders primary index: one range per
-- event, so SHOW RANGES FROM TABLE orders shows real distribution.
-- Applied after seeding (the events table must have rows).
ALTER TABLE ticket_rush.orders SPLIT AT SELECT event_id, '00000000-0000-0000-0000-000000000000'::UUID FROM ticket_rush.events;
