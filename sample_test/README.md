# Sample test

For your convenience, we have provided a list of sample c files so that you can use them to test your project and save time demonstrating each section during eval (as your project demonstration will be timed to a specific limit).

## Setup

1. Copy the `sample_test` folder to your project directory (Pushing it to your repo is optional)

2. Inside the `sample_test` folder, run `make` to compile all the sample c files.

3. Now, you can submit jobs using the compiled binaries `sample_test/<binary_name>`.

4. Refer to the `TEST.md` file. This will help you plan how to demonstrate the functionality of your project. Run the steps beforehand to be prepared for the eval. 

## General Instructions

1. Copy all the commands from TEST.md somewhere so that you can save your time during eval and submit next job quickly (every team member should have a copy of the commands). Having them ready also means you can paste the next job right away, without worrying that the previous job completes before you even finish typing the command.

2. Not all the commands are written out in TEST.md (for example, at some places it just says submit the `leak` job). For those, write down the exact command (with the flags like `-cores`, `-ram`, `-time`) somewhere beforehand, so that you don't waste time typing it during eval.

3. Make sure it works cross device, for example, 1st member may be asked to run the scheduler, 2nd and 3rd member may be asked to run the workers, and any two members may be asked to run clients.

4. Don't use the executables blindly. Go through the C files in `sample_test/src` as well to have a better understanding of what each of them does.

> **Note** : These sample tests don't cover all the edge cases. An autograder may be used to decide the final code marks.