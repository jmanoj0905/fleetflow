-- Vehicles are implicit (referenced by id). Seed a fixed fleet for availability reads.
CREATE TABLE vehicle (
    id     BIGINT PRIMARY KEY,
    make   VARCHAR(50) NOT NULL,
    model  VARCHAR(50) NOT NULL
);

INSERT INTO vehicle (id, make, model) VALUES
    (1, 'Toyota', 'Corolla'),
    (2, 'BMW', '3 Series'),
    (3, 'Tesla', 'Model 3'),
    (4, 'Ford', 'Focus'),
    (5, 'Audi', 'A4');
