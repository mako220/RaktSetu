-- Synthetic seed data for RaktSetu (learning/portfolio use only)

INSERT INTO hospitals (id, name, location) VALUES
    ('11111111-1111-1111-1111-111111111101', 'City General Hospital', ST_SetSRID(ST_MakePoint(77.2090, 28.6139), 4326)::geography),
    ('11111111-1111-1111-1111-111111111102', 'Metro Trauma Center',   ST_SetSRID(ST_MakePoint(77.2245, 28.6304), 4326)::geography),
    ('11111111-1111-1111-1111-111111111103', 'Sunrise Medical Hub',   ST_SetSRID(ST_MakePoint(77.1855, 28.5921), 4326)::geography)
ON CONFLICT (id) DO NOTHING;

INSERT INTO blood_banks (id, name, location) VALUES
    ('22222222-2222-2222-2222-222222222201', 'Central Red Cross Bank', ST_SetSRID(ST_MakePoint(77.2167, 28.6200), 4326)::geography),
    ('22222222-2222-2222-2222-222222222202', 'North District Bank',    ST_SetSRID(ST_MakePoint(77.2100, 28.6500), 4326)::geography),
    ('22222222-2222-2222-2222-222222222203', 'South Care Blood Bank',  ST_SetSRID(ST_MakePoint(77.1950, 28.5700), 4326)::geography)
ON CONFLICT (id) DO NOTHING;

INSERT INTO donors (id, name, blood_group, last_donation_at, location, available, phone) VALUES
    ('33333333-3333-3333-3333-333333333301', 'Aarav Sharma',   'O-',  NOW() - INTERVAL '120 days', ST_SetSRID(ST_MakePoint(77.2120, 28.6150), 4326)::geography, TRUE,  '+91-9000000001'),
    ('33333333-3333-3333-3333-333333333302', 'Priya Verma',    'O+',  NULL,                        ST_SetSRID(ST_MakePoint(77.2180, 28.6220), 4326)::geography, TRUE,  '+91-9000000002'),
    ('33333333-3333-3333-3333-333333333303', 'Rohan Mehta',    'A+',  NOW() - INTERVAL '45 days',  ST_SetSRID(ST_MakePoint(77.2050, 28.6100), 4326)::geography, TRUE,  '+91-9000000003'),
    ('33333333-3333-3333-3333-333333333304', 'Neha Kapoor',    'B-',  NOW() - INTERVAL '180 days', ST_SetSRID(ST_MakePoint(77.2300, 28.6350), 4326)::geography, TRUE,  '+91-9000000004'),
    ('33333333-3333-3333-3333-333333333305', 'Vikram Nair',    'AB+', NULL,                        ST_SetSRID(ST_MakePoint(77.1900, 28.5950), 4326)::geography, FALSE, '+91-9000000005')
ON CONFLICT (id) DO NOTHING;

-- Sample blood units (including near-expiry platelets for Expiry Scanner testing)
INSERT INTO blood_units (id, bank_id, blood_group, component, collected_at, expires_at, status) VALUES
    ('44444444-4444-4444-4444-444444444401', '22222222-2222-2222-2222-222222222201', 'O-',  'red_cells', NOW() - INTERVAL '10 days', NOW() + INTERVAL '32 days', 'available'),
    ('44444444-4444-4444-4444-444444444402', '22222222-2222-2222-2222-222222222201', 'O+',  'red_cells', NOW() - INTERVAL '5 days',  NOW() + INTERVAL '37 days', 'available'),
    ('44444444-4444-4444-4444-444444444403', '22222222-2222-2222-2222-222222222201', 'A+',  'platelets', NOW() - INTERVAL '4 days',  NOW() + INTERVAL '24 hours', 'available'),
    ('44444444-4444-4444-4444-444444444404', '22222222-2222-2222-2222-222222222202', 'B-',  'red_cells', NOW() - INTERVAL '2 days',  NOW() + INTERVAL '40 days', 'available'),
    ('44444444-4444-4444-4444-444444444405', '22222222-2222-2222-2222-222222222203', 'AB+', 'plasma',    NOW() - INTERVAL '30 days', NOW() + INTERVAL '335 days', 'available')
ON CONFLICT (id) DO NOTHING;
