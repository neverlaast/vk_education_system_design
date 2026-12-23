import sys

def mapper():

    for line in sys.stdin: # input mapper
        for word in line.lower().split():
            if len(word) > 4: # check length
                print(f"{word}\t1") # output mapper

def reducer():
    current_word = None
    current_count = 0

    for line in sys.stdin: # input reducer
        word, count = line.strip().split("\t", 1)
        count = int(count)
        
        if word == current_word:
            current_count += count
        else:
            if current_word is not None:        
                print(f"{current_word}\t{current_count}") # output reducer
                
            current_word = word
            current_count = count
            
    print(f"{current_word}\t{current_count}") # last word

if __name__ == "__main__":
    
    mode = sys.argv[1]
    if mode == "mapper":
        mapper()
    elif mode == "reducer":
        reducer()
