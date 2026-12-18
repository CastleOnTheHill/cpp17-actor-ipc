#include "protocol.h"
#include <string.h>

int VerifyC(ArAddress address) {
    Sample input = {42, 0};
    Sample output = {0, 0};
    uint64_t id = 0;
    ArRequest request = {Echo, &input, sizeof(input)};
    ArResponse response = ArMakeResponse(&output, sizeof(output));
    if (ArSend(address, Ignore, &input, sizeof(input), &id) != ArOk || !id) {
        return 1;
    }
    if (ArCall(address, request, &response, 2000) != ArOk) {
        return 2;
    }
    if (response.size != sizeof(output) || response.typeId != Response || output.value != 43) {
        return 3;
    }
    return strcmp(ArStrError(ArOk), "OK");
}
