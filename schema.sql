PRAGMA auto_vacuum = INCREMENTAL;
PRAGMA incremental_vacuum(5);

CREATE TABLE ChatMessages (
	PostTime TEXT NOT NULL,
	Channel TEXT NOT NULL,
	Name TEXT NOT NULL,
	Color INTEGER,
	Message TEXT NOT NULL
);
