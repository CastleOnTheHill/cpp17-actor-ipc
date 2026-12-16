#include "protocol.h"
#include <string.h>

int VerifyC(ArAddress address) {
    Sample input = {42, 0};
    Sample output = {0, 0};
    uint64_t id = 0;
    uint32_t type = 0;
    size_t size = sizeof(output);
    if (ArSend(address, Ignore, &input, sizeof(input), &id) != ArOk || !id)
        return 1;
    if (ArCall(address, Echo, &input, sizeof(input), &type, &output, &size, 2000) != ArOk)
        return 2;
    if (size != sizeof(output) || type != Response || output.value != 43)
        return 3;
    return strcmp(ArStrError(ArOk), "OK");
}
