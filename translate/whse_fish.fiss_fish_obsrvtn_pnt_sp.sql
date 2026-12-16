-- The source lists the values of life_stage_code / life_stage and activity_code /
-- activity in no fixed order (eg A,J / Adult,Juvenile one week, J,A / Juvenile,Adult
-- the next). life_stage_code and activity_code are in hash_columns, so a reordering
-- would log an unchanged record as deleted and inserted. Sort each list of codes, and
-- its names in the same order.

-- the codes, sorted (null and '' kept as they are)
CREATE TEMP MACRO sorted_codes(codes) AS
    CASE
        WHEN codes != '' THEN array_to_string(list_sort(string_split(codes, ',')), ',')
        ELSE codes
    END;

-- the names, in the order that sorts their codes (list_grade_up: the positions of the
-- codes in sorted order). Names that aren't one per code (eg null, or one missing) are
-- kept as they are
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
