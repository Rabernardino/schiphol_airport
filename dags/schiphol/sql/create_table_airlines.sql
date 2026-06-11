

CREATE TABLE IF NOT EXISTS airlines (
    id SERIAL PRIMARY KEY,
    iata VARCHAR(8) NOT NULL,
    icao VARCHAR(8) NOT NULL,
    nvls VARCHAR(8) NOT NULL,
    name TEXT NOT NULL,
    UNIQUE (iata, icao, nvls),
    CHECK(
        iata = UPPER(iata) AND icao = UPPER(icao)
    )    
);