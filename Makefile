CFLAGS = -fdiagnostics-color=always -g -Wall

LINK_TARGET = dragonshell
OBJS = dragonshell.o libdragonshell.o

REBUILDABLES = $(OBJS) $(LINK_TARGET)

all: $(LINK_TARGET)
	@echo Done
clean:
	-rm -f $(REBUILDABLES)
	@echo Cleaned

$(LINK_TARGET): $(OBJS)
	gcc $^ -o $@

%.o: %.c
	gcc -c $(CFLAGS) $< -o $@

compile: $(OBJS)
