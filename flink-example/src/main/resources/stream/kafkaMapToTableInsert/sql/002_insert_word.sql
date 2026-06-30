INSERT INTO print_word_sink
SELECT WORD, WORD_LENGTH
FROM word_view;
