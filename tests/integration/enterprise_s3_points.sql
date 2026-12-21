-- Run four clients with client_id=0..3 on both the restore and the mount.
-- Touch scattered key ranges without sharing an output file or relying on timing.
SELECT f.id, f.rev, md5(f.payload)
FROM generate_series(0, 63) AS n
JOIN fact AS f ON f.id = 1 + ((n * 4 + :client_id) * 104729) % :rows
ORDER BY f.id;
