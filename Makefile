# Compiler and flags
CC = gcc
CFLAGS = -std=c99 -Wall -Wextra -pedantic -pthread -g -fdiagnostics-color=always

# Targets and objects
TARGET = ggg
OBJS = testqueue.o

# Phony targets
.PHONY: all clean compile run

# Default target
all: $(TARGET)
	@echo "Build complete: $(TARGET)"

test_queue: testqueue.o
	$(CC) $(CFLAGS) -o $@ $^

# Link final executable
$(TARGET): $(OBJS)
	$(CC) $(CFLAGS) -o $@ $^

# Compile rule for .c -> .o
%.o: %.c
	$(CC) $(CFLAGS) -c $< -o $@

# Convenience build without linking
compile: $(OBJS)
	@echo "Objects compiled."

# Run target
run: $(TARGET)
	./$(TARGET)

# Clean up build artifacts
clean:
	@rm -f $(OBJS) $(TARGET)
	@echo "Cleaned."
