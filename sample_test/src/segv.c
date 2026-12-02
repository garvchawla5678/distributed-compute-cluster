// Crashes with a segmentation fault 
// It writes far past into memory the program does not own.
int arr[5];

int main(void) {
    arr[100000000] = 1;
    return 0;
}
