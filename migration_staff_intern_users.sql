BEGIN;

ALTER TABLE public."Users"
    ADD COLUMN IF NOT EXISTS "staffStatus" text DEFAULT 'none';

UPDATE public."Users" AS u
SET "staffStatus" = LOWER(p."staffStatus")
FROM public."People" AS p
WHERE u."person_id"::text = p."_id"::text
  AND LOWER(COALESCE(NULLIF(BTRIM(u."staffStatus"), ''), 'none')) = 'none'
  AND LOWER(COALESCE(NULLIF(BTRIM(p."staffStatus"), ''), 'none')) IN ('staff', 'intern');

UPDATE public."Users"
SET "staffStatus" = CASE LOWER(COALESCE(NULLIF(BTRIM("staffStatus"), ''), 'none'))
    WHEN 'staff' THEN 'staff'
    WHEN 'intern' THEN 'intern'
    ELSE 'none'
END;

ALTER TABLE public."Users"
    ALTER COLUMN "staffStatus" SET DEFAULT 'none',
    ALTER COLUMN "staffStatus" SET NOT NULL;

COMMIT;
