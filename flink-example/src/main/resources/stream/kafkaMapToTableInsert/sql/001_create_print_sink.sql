CREATE TEMPORARY TABLE print_word_sink (
  WORD STRING,
  WORD_LENGTH INT
) WITH (
  'connector' = 'print'
);
