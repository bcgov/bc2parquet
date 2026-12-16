-- The source lists the values of life_stage_code / life_stage and activity_code /
-- activity in no fixed order (eg A,J / Adult,Juvenile one week, J,A / Juvenile,Adult
-- the next). life_stage_code and activity_code are in hash_columns, so a reordering
-- would log an unchanged record as deleted and inserted. Sort each list of codes,
-- keeping each name with its code. Null and empty values are kept as they are (codes
-- without names are sorted, names without codes aren't), as are lists of codes and
-- names that don't pair up.

-- the codes (i = 1) or names (i = 2) of a pair of comma-separated lists, sorted by code
CREATE TEMP MACRO sorted_pair(codes, names, i) AS
    CASE
        WHEN codes IS NULL OR codes = '' THEN (codes, names)[i]
        WHEN i = 2 AND names IS NULL THEN NULL
        -- names that don't pair up with the codes: left as they are
        WHEN names IS NOT NULL AND len(string_split(codes, ',')) != len(string_split(names, ','))
            THEN (codes, names)[i]
        ELSE array_to_string(
            list_transform(
                list_sort(list_zip(string_split(codes, ','), string_split(names, ','))),
                lambda p: p[i]
            ),
            ','
        )
    END;

SELECT * REPLACE (
    sorted_pair(life_stage_code, life_stage, 1) AS life_stage_code,
    sorted_pair(life_stage_code, life_stage, 2) AS life_stage,
    sorted_pair(activity_code, activity, 1) AS activity_code,
    sorted_pair(activity_code, activity, 2) AS activity
)
FROM source
