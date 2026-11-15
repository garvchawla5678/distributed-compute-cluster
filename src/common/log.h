#ifndef LOG_H
#define LOG_H

void log_line(const char *tag, const char *fmt, ...)
    __attribute__((format(printf, 2, 3)));

#endif 
