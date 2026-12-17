-- WHAT THIS CHANGES
--
-- The source lists the values of life_stage_code / life_stage and activity_code /
-- activity in no fixed order: the same record can be A,J / Adult,Juvenile one week
-- and J,A / Juvenile,Adult the next. life_stage_code and activity_code are in
-- hash_columns, so a reordering would log an unchanged record as deleted and inserted.
--
-- This sorts each list of codes, and puts its names in the same order, so each name
-- stays next to its code. No value is added, removed or edited: only the order of the
-- values within each list changes.
--
--   source:      life_stage_code = 'J,A'   life_stage = 'Juvenile,Adult'
--   translated:  life_stage_code = 'A,J'   life_stage = 'Adult,Juvenile'
--
-- Kept as they are:
--   - null and empty ('') codes, and their names
--   - names that aren't one per code (eg null, or one missing): the codes are still
--     sorted, since they're the key
--   - names without codes
--   - every other column

-- the codes, sorted (null and '' kept as they are)
--   'J,A' -> 'A,J'
CREATE TEMP MACRO sorted_codes(codes) AS
    CASE
        WHEN codes != '' THEN array_to_string(list_sort(string_split(codes, ',')), ',')
        ELSE codes
    END;

-- the names, in the order that sorts their codes. Two steps, from the inside out:
--   1. list_grade_up(codes): the positions of the codes, in sorted order. It sorts
--      nothing itself: for codes [R, S, A] it gives [3, 1, 2] (A is at position 3, R
--      at 1, S at 2)
--   2. list_select(names, positions): the names at those positions, in that order.
--      This is what reorders the names: [Rearing, Spawning, Adult] with [3, 1, 2]
--      gives [Adult, Rearing, Spawning], the same order as the sorted codes [A, R, S]
-- The names are never compared with each other: their order comes from the codes.
-- Names that aren't one per code are kept as they are (null names have no length, so
-- they're kept too)
CREATE TEMP MACRO sorted_names(codes, names) AS
    CASE
        WHEN len(string_split(codes, ',')) = len(string_split(names, ','))
            THEN array_to_string(
                list_select(string_split(names, ','), list_grade_up(string_split(codes, ','))),
                ','
            )
        ELSE names
    END;

SELECT * REPLACE (
    sorted_codes(life_stage_code) AS life_stage_code,
    sorted_names(life_stage_code, life_stage) AS life_stage,
    sorted_codes(activity_code) AS activity_code,
    sorted_names(activity_code, activity) AS activity
)
FROM source
