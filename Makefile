.PHONY: build test clean bench

build:
	mvn compile -q

test:
	mvn test

clean:
	mvn clean -q

bench:
	mvn test -Dtest=*Bench* -q

package:
	mvn package -DskipTests -q
