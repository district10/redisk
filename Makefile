PYTHON ?= python3
VERSION = $(shell awk -F "'" '/^__version__ = / { print $$2 }' src/redisk/__init__.py)
SDIST = dist/redisk-$(VERSION).tar.gz

.PHONY: all test clean sdist check-sdist release

all: test

test:
	PYTHONPATH=src $(PYTHON) -m pytest

clean:
	rm -f dist/redisk-*.tar.gz dist/redisk-*.whl

sdist:
	$(PYTHON) -m pipx run build --sdist

check-sdist:
	test -n "$(VERSION)"
	twine check --strict "$(SDIST)"

release: check-sdist
	twine upload "$(SDIST)" -r pypi
